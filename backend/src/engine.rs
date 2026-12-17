//! Sizing, preview, parallel dispatch, and bulk modify / cancel.
use crate::{limits::Api, broker::{BrokerOrder, Brokers, PlaceError, Position}, db::{Account, Db, OrderRow, FINAL}, instruments::{Instrument, Kind, Leg, SCALE}};
use crate::basket::BasketPlan;
use anyhow::{bail, Result};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, HashMap, HashSet}, sync::{Arc, Mutex}, time::{Duration, Instant}};

const PLAN_TTL: Duration = Duration::from_secs(30);

/// What the user enters. Symbols, lot sizes, ticks and freeze limits come from the instrument master.
#[derive(Clone, Debug, Deserialize)]
pub struct Ticket {
    pub instrument_id: String,
    #[serde(default)] pub side: String,
    pub product: String,
    pub order_type: String,
    pub price: f64,
    #[serde(default)] pub trigger_price: f64,
    /// Base lots, before each client's multiplier.
    #[serde(default)] pub lots: i64,
    /// true = close what each account actually holds (multiplier is ignored).
    #[serde(default)] pub exit: bool,
    pub account_ids: Vec<i64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlanLine {
    pub account_id: i64,
    pub account: String,
    pub side: String,
    pub lots: i64,
    /// Broker symbol and broker quantity actually sent.
    pub symbol: String,
    pub token: String,
    pub qty_per_lot: i64,
    pub quantity: i64,
    pub slices: Vec<i64>,
    pub available: f64,
    pub required: f64,
    pub skip_reason: String,
}

/// Last positions read from one account's broker.
#[derive(Clone, Debug, Serialize)]
pub struct Holdings {
    pub positions: Vec<Position>,
    pub error: String,
    /// When the figures last changed, IST.
    pub changed: String,
}

pub struct Engine {
    /// Cache, so the screen never waits for a broker.
    pub holdings: Mutex<BTreeMap<i64, Holdings>>,
    reading: Mutex<HashSet<i64>>,
    pub db: Db,
    pub brokers: Brokers,
    /// Angel One's order unit for commodities is unconfirmed, so it stays off until tested.
    pub angel_commodity: bool,
    plans: Mutex<HashMap<String, (Instant, Ticket, Instrument, Vec<PlanLine>)>>,
    pub(crate) baskets: Mutex<HashMap<String, BasketPlan>>,
    pub(crate) protecting: tokio::sync::Mutex<()>,
    /// Signalled when a fill arrives, so its stop-loss is placed at once.
    pub changed: tokio::sync::Notify,
    polling: Mutex<HashSet<i64>>,
    /// Latest live price per "exchange type|token", from the market data feed.
    pub ltp: Mutex<HashMap<String, f64>>,
    /// Accounts whose live order stream is connected, and whether the live price feed is.
    pub order_streams: Mutex<HashSet<i64>>,
    pub prices_live: std::sync::atomic::AtomicBool,
}

fn on_tick(price: f64, tick: i64) -> bool {
    tick > 0 && price.is_finite() && price > 0.0 && (price * SCALE).round() as i64 % tick == 0
}

/// Checks a price against the instrument's tick size.
pub fn check_price(i: &Instrument, price: f64) -> Result<()> {
    if !on_tick(price, i.tick_size) { bail!("price must be positive and a multiple of {}", i.tick_size as f64 / SCALE); }
    Ok(())
}

impl Ticket {
    pub fn validate(&self, i: &Instrument) -> Result<()> {
        if !i.tradable { bail!("{} cannot be traded", i.display); }
        if !self.exit && !["BUY", "SELL"].contains(&self.side.as_str()) { bail!("side must be BUY or SELL"); }
        if !["LIMIT", "SL"].contains(&self.order_type.as_str()) { bail!("only LIMIT and SL (stop-loss limit) are allowed"); }
        let allowed: &[&str] = if i.kind == Kind::Equity { &["MIS", "CNC"] } else { &["MIS", "NRML"] };
        if !allowed.contains(&self.product.as_str()) { bail!("product must be {} for this instrument", allowed.join(" or ")); }
        check_price(i, self.price)?;
        if self.order_type == "SL" { check_price(i, self.trigger_price).map_err(|e| anyhow::anyhow!("trigger {e}"))?; }
        if !self.exit && !(1..=100_000).contains(&self.lots) { bail!("lots must be between 1 and 100000"); }
        Ok(())
    }
}

/// The broker-specific side of an instrument. The fake broker borrows whichever exists.
pub fn leg_for<'a>(i: &'a Instrument, broker: &str) -> Option<&'a Leg> {
    match broker {
        "zerodha" => i.zerodha.as_ref(),
        "angel" => i.angel.as_ref(),
        _ => i.zerodha.as_ref().or(i.angel.as_ref()),
    }
}

/// Whole lots only, always rounded down.
pub fn sized_lots(base_lots: i64, multiplier: f64) -> i64 {
    ((base_lots as f64 * multiplier) + 1e-9).floor().max(0.0) as i64
}

/// Splits lots into broker quantities, none above the exchange freeze limit.
pub fn slices(lots: i64, qty_per_lot: i64, max_lots: Option<i64>) -> Vec<i64> {
    let max = max_lots.unwrap_or(lots);
    let mut left = lots;
    let mut out = Vec::new();
    while left > 0 && max > 0 {
        let n = left.min(max);
        out.push(n * qty_per_lot);
        left -= n;
    }
    out
}

pub(crate) fn now_stamp() -> String {
    format!("{} {}", crate::db::today(), chrono::Utc::now().format("%H:%M:%S%.3fZ"))
}

pub(crate) fn row(t: &Ticket, i: &Instrument, a: &Account, batch: &str, line: &PlanLine, quantity: i64) -> OrderRow {
    OrderRow {
        id: 0, batch: batch.into(), account_id: a.id, account: a.name.clone(),
        tag: format!("t{}", &uuid::Uuid::new_v4().simple().to_string()[..19]),
        broker_order_id: String::new(), exchange: i.exchange.clone(), symbol: line.symbol.clone(), token: line.token.clone(),
        instrument_id: i.id.clone(), display: i.display.clone(), qty_per_lot: line.qty_per_lot,
        role: String::new(), parent_tag: String::new(), sl_rule: String::new(),
        side: line.side.clone(), product: t.product.clone(), order_type: t.order_type.clone(), quantity,
        price: t.price, trigger_price: if t.order_type == "SL" { t.trigger_price } else { 0.0 },
        status: "SENDING".into(), filled: 0, avg_price: 0.0, message: String::new(), latency_ms: 0,
        created: now_stamp(),
    }
}

impl Engine {
    pub fn new(db: Db, brokers: Brokers) -> Arc<Self> {
        Arc::new(Self { holdings: Default::default(), reading: Default::default(), db, brokers, angel_commodity: false, plans: Default::default(), baskets: Default::default(), protecting: Default::default(),
            changed: Default::default(), polling: Default::default(),
            ltp: Default::default(), order_streams: Default::default(), prices_live: Default::default() })
    }

    /// Sends already-recorded orders in parallel. Spawned, so they finish even if the browser disconnects.
    pub(crate) async fn dispatch(self: &Arc<Self>, jobs: Vec<(Account, OrderRow)>) -> Vec<OrderRow> {
        let tasks = jobs.into_iter().map(|(a, mut o)| {
            let engine = self.clone();
            tokio::spawn(async move {
                let slot = if o.role == "SL" {
                    engine.brokers.limits.acquire_urgent(&a.broker, a.id).await
                } else {
                    engine.brokers.limits.acquire(&a.broker, a.id, Api::Order).await
                };
                let start = Instant::now();
                let result = match slot {
                    Ok(()) => engine.brokers.place(&a, &o).await,
                    Err(e) => Err(PlaceError::Rejected(e.to_string())),
                };
                match result {
                    Ok(id) => { o.broker_order_id = id; o.status = "PLACED".into(); }
                    Err(PlaceError::Rejected(m)) => { o.status = "REJECTED".into(); o.message = m; }
                    Err(PlaceError::Unknown(m)) => { o.status = "UNKNOWN".into(); o.message = m; }
                }
                o.latency_ms = start.elapsed().as_millis() as i64;
                if let Err(e) = engine.db.save_sent(&o) { tracing::error!("could not save order {}: {e}", o.tag); }
                o
            })
        });
        join_all(tasks).await.into_iter().filter_map(Result::ok).collect()
    }

    pub(crate) fn check_live(&self, a: &Account, i: &Instrument, fresh: bool) -> Result<()> {
        if a.broker == "fake" { return Ok(()); }
        if !self.brokers.live { bail!("live trading is off"); }
        if !fresh { bail!("today's instrument list is not loaded"); }
        if a.broker == "angel" && ["MCX", "NCDEX", "NCO"].contains(&i.exchange.as_str()) && !self.angel_commodity {
            bail!("Angel One commodity orders are off until tested (ANGEL_COMMODITY=true)");
        }
        Ok(())
    }

    async fn plan_line(&self, t: &Ticket, i: &Instrument, fresh: bool, a: &Account) -> PlanLine {
        let mut line = PlanLine { account_id: a.id, account: a.name.clone(), side: t.side.clone(), lots: 0,
            symbol: String::new(), token: String::new(), qty_per_lot: 1, quantity: 0,
            slices: vec![], available: 0.0, required: 0.0, skip_reason: String::new() };
        if let Err(e) = self.size(t, i, fresh, a, &mut line).await {
            line.skip_reason = e.to_string();
        }
        line
    }

    async fn size(&self, t: &Ticket, i: &Instrument, fresh: bool, a: &Account, line: &mut PlanLine) -> Result<()> {
        if !a.enabled { bail!("account is switched off"); }
        if !a.logged_in() { bail!("not logged in today"); }
        let Some(leg) = leg_for(i, &a.broker) else { bail!("this broker does not list the instrument") };
        line.symbol = leg.symbol.clone();
        line.token = leg.token.clone();
        line.qty_per_lot = leg.qty_per_lot;
        self.check_live(a, i, fresh)?;
        self.brokers.verify_ip(a).await?;
        if t.exit {
            // Open orders could still fill and change the position, so they must be cleared first.
            let open = self.db.orders()?.iter().any(|o| o.account_id == a.id && o.instrument_id == i.id
                && !FINAL.contains(&o.status.as_str()));
            if open { bail!("has unfinished orders in this instrument; cancel or refresh first"); }
            let held: i64 = self.brokers.positions(a).await?.iter()
                .filter(|p| p.symbol == leg.symbol && p.exchange == i.exchange && p.product == t.product)
                .map(|p| p.quantity).sum();
            if held == 0 { bail!("no open position"); }
            // Also catches a broker reporting positions in a different unit than expected.
            if held % leg.qty_per_lot != 0 { bail!("position {held} is not a whole number of lots; close it in the broker app"); }
            line.side = if held > 0 { "SELL" } else { "BUY" }.into();
            line.lots = held.abs() / leg.qty_per_lot;
        } else {
            line.lots = sized_lots(t.lots, a.multiplier);
            if line.lots == 0 { bail!("multiplier gives less than one lot"); }
        }
        line.quantity = line.lots * leg.qty_per_lot;
        if !t.exit {
            let probe = row(t, i, a, "", line, line.quantity);
            line.available = self.brokers.available_margin(a, &i.exchange).await?;
            line.required = self.brokers.required_margin(a, &probe).await?;
            if line.required > line.available { bail!("not enough margin"); }
        }
        line.slices = slices(line.lots, leg.qty_per_lot, i.max_lots_per_order);
        if line.slices.len() > 20 { bail!("more than 20 slices; reduce the lots"); }
        Ok(())
    }

    /// Does all slow checks up front so that sending has none. Also warms each proxy connection.
    /// `fresh` says whether the instrument came from today's files.
    pub async fn preview(&self, t: Ticket, i: Instrument, fresh: bool) -> Result<(String, Vec<PlanLine>)> {
        t.validate(&i)?;
        let accounts = self.db.accounts()?;
        let mut ids = t.account_ids.clone();
        ids.sort();
        ids.dedup();
        let chosen: Vec<&Account> = accounts.iter().filter(|a| ids.contains(&a.id)).collect();
        if chosen.is_empty() { bail!("select at least one account"); }
        let lines = join_all(chosen.iter().map(|a| self.plan_line(&t, &i, fresh, a))).await;
        let plan_id = uuid::Uuid::new_v4().to_string();
        let mut plans = self.plans.lock().unwrap();
        plans.retain(|_, p| p.0.elapsed() < PLAN_TTL);
        plans.insert(plan_id.clone(), (Instant::now(), t, i, lines.clone()));
        Ok((plan_id, lines))
    }

    /// Sends a previewed plan. A plan is removed on use, so a double click cannot send twice.
    pub async fn send(self: &Arc<Self>, plan_id: &str) -> Result<Vec<OrderRow>> {
        let Some((made, ticket, instrument, lines)) = self.plans.lock().unwrap().remove(plan_id) else {
            bail!("preview not found or already sent");
        };
        if made.elapsed() >= PLAN_TTL { bail!("preview is older than 30 seconds; preview again"); }
        let accounts = self.db.accounts()?;
        let mut jobs = Vec::new();
        for line in lines.iter().filter(|l| l.skip_reason.is_empty()) {
            let Some(a) = accounts.iter().find(|a| a.id == line.account_id && a.enabled) else { continue };
            for &q in &line.slices {
                jobs.push((a.clone(), row(&ticket, &instrument, a, plan_id, line, q)));
            }
        }
        self.db.insert_orders(jobs.iter_mut().map(|j| &mut j.1))?; // recorded before anything leaves the server
        Ok(self.dispatch(jobs).await)
    }

    /// A broker's live update or order book line. Wakes the stop-loss placer if something moved.
    pub fn apply_update(&self, account_id: i64, update: &BrokerOrder) -> Result<()> {
        if self.db.apply(account_id, update)? {
            self.changed.notify_one();
        }
        Ok(())
    }

    async fn refresh_account(&self, a: &Account) -> Result<()> {
        for update in self.brokers.order_book(a).await? {
            self.apply_update(a.id, &update)?;
        }
        Ok(())
    }

    fn accounts_with_open_orders(&self) -> Result<Vec<Account>> {
        let open: HashSet<i64> = self.db.orders()?.iter()
            .filter(|o| !FINAL.contains(&o.status.as_str())).map(|o| o.account_id).collect();
        Ok(self.db.accounts()?.into_iter().filter(|a| a.logged_in() && open.contains(&a.id)).collect())
    }

    /// Reads every open account's order book and waits for all of them.
    pub async fn refresh(&self) -> Result<Vec<String>> {
        let accounts = self.accounts_with_open_orders()?;
        let results = join_all(accounts.iter().map(|a| self.refresh_account(a))).await;
        Ok(accounts.iter().zip(results).filter_map(|(a, r)| r.err().map(|e| format!("{}: {e}", a.name))).collect())
    }

    /// Starts an order book read per account without waiting, so one slow client delays nobody else.
    pub fn poll_in_background(self: &Arc<Self>) -> Result<()> {
        for a in self.accounts_with_open_orders()? {
            if !self.polling.lock().unwrap().insert(a.id) { continue; }
            let engine = self.clone();
            tokio::spawn(async move {
                if let Err(e) = engine.refresh_account(&a).await { tracing::warn!("watch {}: {e}", a.name); }
                engine.polling.lock().unwrap().remove(&a.id);
            });
        }
        Ok(())
    }

    /// Starts a positions read per logged-in account and returns at once. Each reply updates the cache
    /// on its own, so one slow client delays nobody else.
    pub fn refresh_positions(self: &Arc<Self>) -> Result<()> {
        let accounts: Vec<Account> = self.db.accounts()?.into_iter().filter(|a| a.logged_in()).collect();
        let removed = {
            let mut cache = self.holdings.lock().unwrap();
            let before = cache.len();
            cache.retain(|id, _| accounts.iter().any(|a| a.id == *id));
            before != cache.len()
        };
        if removed { self.db.positions_changed(); }
        for a in accounts {
            if !self.reading.lock().unwrap().insert(a.id) { continue; }
            let engine = self.clone();
            tokio::spawn(async move {
                let result = engine.brokers.positions(&a).await;
                engine.store_positions(a.id, result);
                engine.reading.lock().unwrap().remove(&a.id);
            });
        }
        Ok(())
    }

    fn store_positions(&self, account_id: i64, result: Result<Vec<Position>>) {
        let now = chrono::Utc::now().with_timezone(&chrono::FixedOffset::east_opt(19_800).unwrap()).format("%H:%M:%S").to_string();
        let mut cache = self.holdings.lock().unwrap();
        let old = cache.get(&account_id);
        let new = match result {
            Ok(positions) => Holdings { positions, error: String::new(), changed: now },
            // Keep the last good figures and say that they are old.
            Err(e) => Holdings { positions: old.map(|h| h.positions.clone()).unwrap_or_default(), error: e.to_string(), changed: now },
        };
        let same = old.is_some_and(|o| o.error == new.error
            && serde_json::to_string(&o.positions).ok() == serde_json::to_string(&new.positions).ok());
        if !same {
            cache.insert(account_id, new);
            drop(cache);
            self.db.positions_changed();
        }
    }

    /// Places stop-losses as soon as fills are known, and polls as a backup to the live streams.
    pub async fn watch(self: Arc<Self>) {
        let mut tick = tokio::time::interval(Duration::from_millis(300));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = self.changed.notified() => {}
                _ = tick.tick() => {
                    if let Err(e) = self.poll_in_background() { tracing::error!("watch failed: {e:#}"); }
                }
            }
            // Sending runs on its own, so later fills are not stuck behind it.
            let engine = self.clone();
            match engine.stops_needed().await {
                Ok(jobs) if !jobs.is_empty() => { tokio::spawn(async move { engine.dispatch(jobs).await }); }
                Ok(_) => {}
                Err(e) => tracing::error!("stop-loss check failed: {e:#}"),
            }
        }
    }

    /// Cancel (price = None) or re-price every unfinished order, optionally limited to one batch.
    /// Stop-losses are left alone unless `stops` is set, so "cancel all" never strips protection.
    pub async fn bulk(&self, batch: Option<&str>, price: Option<(f64, f64)>, stops: bool) -> Result<Vec<String>> {
        let mut errors = self.refresh().await?;
        let accounts = self.db.accounts()?;
        let open: Vec<OrderRow> = self.db.orders()?.into_iter().filter(|o| {
            batch.is_none_or(|b| b == o.batch) && (stops || o.role != "SL") && !FINAL.contains(&o.status.as_str()) && !o.broker_order_id.is_empty()
        }).collect();
        let results = join_all(accounts.iter().map(|a| {
            let mine: Vec<&OrderRow> = open.iter().filter(|o| o.account_id == a.id).collect();
            async move {
                let mut errs = Vec::new();
                for o in mine {
                    if let Err(e) = self.brokers.limits.acquire(&a.broker, a.id, Api::Order).await {
                        errs.push(format!("{}: {e}", a.name));
                        break;
                    }
                    let result = match price {
                        None => self.brokers.cancel(a, o).await,
                        Some((p, trigger)) => {
                            let mut changed = o.clone();
                            changed.price = p;
                            if o.order_type == "SL" { changed.trigger_price = trigger; }
                            match self.brokers.modify(a, &changed).await {
                                Ok(()) => self.db.set_prices(changed.id, changed.price, changed.trigger_price),
                                Err(e) => Err(e),
                            }
                        }
                    };
                    if let Err(e) = result { errs.push(format!("{} {}: {e}", a.name, o.symbol)); }
                }
                errs
            }
        })).await;
        errors.extend(results.into_iter().flatten());
        errors.extend(self.refresh().await?);
        for o in self.db.orders()?.iter().filter(|o| o.status == "UNKNOWN" && o.broker_order_id.is_empty() && batch.is_none_or(|b| b == o.batch)) {
            errors.push(format!("{} {}: outcome unknown, NOT handled here. Check the broker app.", o.account, o.symbol));
        }
        Ok(errors)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{basket::*, db::{check_ip_rule, Creds}};

    fn account(n: i64, broker: &str, ip: &str, family: &str) -> Account {
        Account { id: 0, name: format!("c{n}"), broker: broker.into(), client_id: format!("ID{n}"), multiplier: 1.0 + (n % 3) as f64,
            enabled: true, static_ip: ip.into(), family_group: family.into(),
            proxy_url: if ip.is_empty() { String::new() } else { format!("http://{ip}:3128") },
            creds: Creds { fake_funds: if n % 25 == 0 { 10.0 } else { 1_000_000.0 }, ..Default::default() },
            session: String::new(), session_day: String::new() }
    }

    fn leg(symbol: &str, qty_per_lot: i64) -> Option<Leg> {
        Some(Leg { symbol: symbol.into(), token: "1".into(), qty_per_lot })
    }

    fn crude() -> Instrument {
        Instrument { id: "MCX:1".into(), display: "MCX CRUDEOIL FUT".into(), exchange: "MCX".into(), exchange_token: "1".into(),
            kind: Kind::Future, tradable: true, underlying: "CRUDEOIL".into(), name: "CRUDEOIL".into(), expiry: None, strike: None,
            option_type: None, tick_size: SCALE as i64, max_lots_per_order: Some(10),
            zerodha: leg("CRUDEOIL26DECFUT", 1), angel: leg("CRUDEOIL18DEC26FUT", 100) }
    }

    fn ticket(ids: Vec<i64>) -> Ticket {
        Ticket { instrument_id: "MCX:1".into(), side: "BUY".into(), product: "MIS".into(), order_type: "LIMIT".into(),
            price: 100.0, trigger_price: 0.0, lots: 10, exit: false, account_ids: ids }
    }

    #[test]
    fn lots_convert_to_each_brokers_quantity() {
        let i = crude();
        assert_eq!(slices(25, leg_for(&i, "zerodha").unwrap().qty_per_lot, i.max_lots_per_order), vec![10, 10, 5]);
        assert_eq!(slices(25, leg_for(&i, "angel").unwrap().qty_per_lot, i.max_lots_per_order), vec![1000, 1000, 500]);
        assert_eq!(sized_lots(2, 1.4), 2);
        assert_eq!(sized_lots(1, 0.5), 0);
    }

    #[test]
    fn ticket_is_checked_against_the_instrument() {
        let i = crude();
        let ok = ticket(vec![1]);
        assert!(ok.validate(&i).is_ok());
        assert!(Ticket { price: 100.5, ..ok.clone() }.validate(&i).is_err(), "off tick");
        assert!(Ticket { product: "CNC".into(), ..ok.clone() }.validate(&i).is_err(), "no CNC for futures");
        assert!(Ticket { lots: 0, ..ok.clone() }.validate(&i).is_err());
        assert!(ok.validate(&Instrument { tradable: false, ..i }).is_err());
    }

    #[test]
    fn one_static_ip_per_client_unless_family() {
        let existing = vec![account(1, "zerodha", "10.0.0.1", "")];
        assert!(check_ip_rule(&existing, &account(2, "angel", "10.0.0.1", "")).is_err());
        assert!(check_ip_rule(&existing, &account(2, "angel", "10.0.0.2", "")).is_ok());
        assert!(check_ip_rule(&existing, &account(2, "angel", "", "")).is_err());
        // Logging in needs neither proxy nor IP, but trading does; one without the other is a mistake.
        let bare = account(2, "angel", "", "");
        assert!(crate::db::check_login_rule(&existing, &bare).is_ok());
        assert!(!crate::db::can_trade(&bare));
        let mut half = account(2, "angel", "10.0.0.2", "");
        half.proxy_url.clear();
        assert!(crate::db::check_login_rule(&existing, &half).is_err());
        assert!(crate::db::can_trade(&account(2, "angel", "10.0.0.2", "")));
        let family = vec![account(1, "zerodha", "10.0.0.1", "shah")];
        assert!(check_ip_rule(&family, &account(2, "zerodha", "10.0.0.1", "shah")).is_ok());
    }

    #[tokio::test]
    async fn two_hundred_accounts_end_to_end() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in 1..=200 {
            let id = engine.db.add_account(&account(n, "fake", "", "")).unwrap();
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let (plan, lines) = engine.preview(ticket(ids.clone()), crude(), true).await.unwrap();
        assert_eq!(lines.iter().filter(|l| l.skip_reason == "not enough margin").count(), 8);
        let started = Instant::now();
        let sent = engine.send(&plan).await.unwrap();
        println!("200 accounts, {} child orders, {:?}", sent.len(), started.elapsed());
        assert!(started.elapsed() < Duration::from_secs(3), "accounts must be sent in parallel");
        assert!(sent.iter().all(|o| o.status == "PLACED"));
        assert!(engine.send(&plan).await.is_err(), "a plan can only be sent once");
        assert!(engine.bulk(None, None, false).await.unwrap().is_empty());
        assert!(engine.db.orders().unwrap().iter().all(|o| FINAL.contains(&o.status.as_str())));
        // Exit closes exactly what was filled.
        let mut exit = ticket(ids);
        exit.exit = true;
        let (_, lines) = engine.preview(exit, crude(), true).await.unwrap();
        let held: i64 = engine.db.orders().unwrap().iter().map(|o| o.filled).sum();
        assert_eq!(lines.iter().map(|l| l.quantity).sum::<i64>(), held);
        assert!(engine.db.orders().unwrap().iter().all(|o| o.instrument_id == "MCX:1" && o.symbol == "CRUDEOIL26DECFUT"));
        let mut revs = engine.db.revisions();
        let before = revs.borrow_and_update().positions;
        engine.refresh_positions().unwrap();
        while engine.holdings.lock().unwrap().len() < 200 { tokio::time::sleep(Duration::from_millis(20)).await; }
        assert!(revs.borrow().positions > before);
        let cached: i64 = engine.holdings.lock().unwrap().values().flat_map(|h| &h.positions).map(|p| p.quantity).sum();
        assert_eq!(cached, held);
        assert!(lines.iter().filter(|l| l.quantity > 0).all(|l| l.side == "SELL"));
    }

    fn option(id: &str, symbol: &str) -> Instrument {
        Instrument { id: id.into(), display: symbol.into(), exchange: "NFO".into(), kind: Kind::Option, max_lots_per_order: Some(27),
            tick_size: 500_000, zerodha: leg(symbol, 65), angel: leg(symbol, 65), ..crude() }
    }

    #[test]
    fn autosave_keeps_unsent_fields_and_guards_shared_ips() {
        let db = Db::open(":memory:", &[7u8; 32]).unwrap();
        let first = db.add_account(&account(1, "zerodha", "10.0.0.1", "")).unwrap();
        let second = db.add_account(&account(2, "fake", "", "")).unwrap();
        db.edit_account(second, |a| { a.broker = "angel".into(); Ok(()) }).unwrap(); // incomplete rows are allowed
        db.edit_account(second, |a| { a.creds.pin = "1234".into(); Ok(()) }).unwrap();
        assert!(db.edit_account(second, |a| { a.static_ip = "10.0.0.1".into(); Ok(()) }).is_err());
        let saved = db.account(second).unwrap();
        assert_eq!((saved.creds.pin.as_str(), saved.static_ip.as_str()), ("1234", ""));
        assert!(db.edit_account(second, |a| { a.client_id = "ID1".into(); a.broker = "zerodha".into(); Ok(()) }).is_err(), "duplicate client");
        db.set_session(first, "s").unwrap();
        db.edit_account(first, |a| { a.name = "renamed".into(); Ok(()) }).unwrap();
        assert!(db.account(first).unwrap().logged_in(), "renaming keeps the session");
        assert_eq!(db.changed_since(None), None);
        assert_eq!(db.changed_since(Some(1)), None, "a counter from an earlier run gets everything");
        let now = db.revisions().borrow().orders;
        assert_eq!(db.changed_since(Some(now)), Some(Default::default()));
        db.edit_account(first, |a| { a.creds.api_key = "new".into(); Ok(()) }).unwrap();
        assert!(!db.account(first).unwrap().logged_in(), "a new API key ends it");
    }

    #[test]
    fn stop_prices_round_up_to_the_tick() {
        let rule = |mode, value| SlRule { mode, value, gap: 5.0, tick: 500_000 };
        assert_eq!(stop_prices(&rule(SlMode::Percent, 30.0), 100.0), (130.0, 135.0));
        assert_eq!(stop_prices(&rule(SlMode::Percent, 30.0), 90.05), (117.1, 122.1));
        assert_eq!(stop_prices(&rule(SlMode::Points, 20.0), 90.0), (110.0, 115.0));
        assert_eq!(stop_prices(&rule(SlMode::Price, 140.0), 90.0), (140.0, 145.0));
    }

    #[tokio::test]
    async fn basket_sells_then_covers_exactly_what_filled() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in 1..=20 {
            let id = engine.db.add_account(&account(n, "fake", "", "")).unwrap();
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let legs: Vec<Instrument> = (1..=8).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 2, price: 100.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0 }).collect();
        let ticket = BasketTicket { product: "MIS".into(), legs: specs, account_ids: ids };
        let (plan, lines) = engine.preview_basket(ticket, legs, true).await.unwrap();
        let ready = lines.iter().filter(|l| l.skip_reason.is_empty()).count();
        assert_eq!(ready, 20, "{lines:?}");
        let seen = engine.db.revisions().borrow().orders;
        let sells = engine.send_basket(&plan).await.unwrap();
        assert_eq!(engine.db.changed_since(Some(seen)).unwrap(), sells.iter().map(|o| o.id).collect());
        assert_eq!(sells.len(), 160);
        assert!(sells.iter().all(|o| o.side == "SELL" && o.status == "PLACED"));

        engine.watch_once().await.unwrap();
        engine.watch_once().await.unwrap(); // a second pass must not add more stops
        let all = engine.db.orders().unwrap();
        let sum = |role: &str, f: fn(&OrderRow) -> i64| all.iter().filter(|o| o.role == role).map(f).sum::<i64>();
        assert!(sum("ENTRY", |o| o.filled) > 0 && sum("ENTRY", |o| o.filled) < sum("ENTRY", |o| o.quantity));
        assert_eq!(sum("SL", |o| o.quantity), sum("ENTRY", |o| o.filled));
        for sl in all.iter().filter(|o| o.role == "SL") {
            assert_eq!((sl.side.as_str(), sl.order_type.as_str(), sl.status.as_str()), ("BUY", "SL", "TRIGGER PENDING"));
            assert_eq!((sl.trigger_price, sl.price), (130.0, 135.0));
        }
        assert!(alerts(&all).is_empty());

        // "Cancel all" removes unfilled sells but keeps every stop-loss.
        let batch = plan.as_str();
        engine.bulk(None, None, false).await.unwrap();
        assert!(engine.db.orders().unwrap().iter().filter(|o| o.role == "SL").all(|o| o.status == "TRIGGER PENDING"));
        // Cancelling stops is explicit, is flagged, and is not silently undone.
        engine.bulk(Some(batch), None, true).await.unwrap();
        engine.watch_once().await.unwrap();
        let all = engine.db.orders().unwrap();
        assert!(all.iter().filter(|o| o.role == "SL").all(|o| o.status == "CANCELLED"));
        assert!(alerts(&all).iter().any(|a| a.message.starts_with("NO STOP-LOSS")));
        assert!(!engine.retry_stops(batch).await.unwrap().is_empty());
        engine.watch_once().await.unwrap();
        assert!(alerts(&engine.db.orders().unwrap()).is_empty());
    }

    /// cargo test --release bench -- --ignored --nocapture
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn bench_200_accounts_18_legs() {
        let path = std::env::temp_dir().join(format!("te-bench-{}.db", uuid::Uuid::new_v4()));
        let engine = Engine::new(Db::open(path.to_str().unwrap(), &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in 1..=200 {
            let id = engine.db.add_account(&account(n * 10 + 1, "fake", "", "")).unwrap(); // every account fills fully
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let legs: Vec<Instrument> = (1..=18).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 1, price: 100.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0 }).collect();
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: ids }, legs, true).await.unwrap();
        let start = Instant::now();
        let sender = engine.clone();
        let sending = tokio::spawn(async move { sender.send_basket(&plan).await.unwrap().len() });
        let watcher = engine.clone();
        let watching = tokio::spawn(watcher.watch());
        let (mut first_sent, mut first_stop, mut sells_done) = (None, None, None);
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let all = engine.db.orders().unwrap();
            if first_sent.is_none() && all.iter().any(|o| o.role == "ENTRY" && o.status != "SENDING") { first_sent = Some(start.elapsed()); }
            let stops = all.iter().filter(|o| o.role == "SL" && o.status != "SENDING").count();
            if first_stop.is_none() && stops > 0 { first_stop = Some(start.elapsed()); }
            // The fake broker leaves some accounts unfilled on purpose: cover what actually filled.
            if sells_done.is_none() && sending.is_finished() { sells_done = Some(start.elapsed()); }
            let filled = all.iter().filter(|o| o.role == "ENTRY" && o.filled > 0).count();
            if sells_done.is_some() && filled > 0 && stops == filled { break; }
            assert!(start.elapsed() < Duration::from_secs(120), "only {stops} stops");
        }
        println!("first sell accepted {:?} | first stop {:?} | all sells {:?} | all stops {:?}", first_sent.unwrap(), first_stop.unwrap(), sells_done.unwrap(), start.elapsed());
        let all = engine.db.orders().unwrap();
        let count = |role: &str| all.iter().filter(|o| o.role == role).count();
        println!("sell orders {} | stop orders {}", count("ENTRY"), count("SL"));
        // Per stop: time from the sell being created to its stop being recorded.
        let at = |o: &OrderRow| chrono::NaiveTime::parse_from_str(&o.created[11..23], "%H:%M:%S%.3f").unwrap();
        let sells: HashMap<&str, &OrderRow> = all.iter().filter(|o| o.role == "ENTRY").map(|o| (o.tag.as_str(), o)).collect();
        let mut gaps: Vec<i64> = all.iter().filter(|o| o.role == "SL").map(|o| (at(o) - at(sells[o.parent_tag.as_str()])).num_milliseconds()).collect();
        gaps.sort();
        println!("sell created to stop recorded: median {} ms, worst {} ms", gaps[gaps.len() / 2], gaps[gaps.len() - 1]);
        sending.await.unwrap();
        watching.abort();
        let _ = std::fs::remove_file(path);
    }
}
