//! Sizing, preview, parallel dispatch, and bulk modify / cancel.
use crate::{limits::Api, broker::{BrokerOrder, Brokers, PlaceError, Position}, db::{Account, Db, OrderRow, FINAL}, instruments::{Instrument, Kind, Leg, SCALE}};
use crate::basket::BasketPlan;
use anyhow::{bail, Result};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, HashMap, HashSet}, sync::{Arc, Mutex}, time::{Duration, Instant}};

const PLAN_TTL: Duration = Duration::from_secs(30);
/// How long the sold legs wait for the bought (hedge) legs to fill before they are given up.
const HEDGE_WAIT: Duration = Duration::from_secs(5);
/// Every account is looked at this often whether or not anything changed: logins, retries and whatever was missed.
const FULL_PASS: Duration = Duration::from_secs(2);

/// A broker's "too many requests" answer. It is a refusal at the door: nothing was created, so asking again is safe.
pub(crate) fn rate_limited(message: &str) -> bool {
    let m = message.to_lowercase();
    m.contains("http 429") || m.contains("http 403") || m.contains("access rate") || m.contains("too many requests")
}
/// Shown on an order whose cancel the broker accepted, until its own update arrives.
const CANCEL_SENT: &str = "Cancel sent";
/// A sent order with no live message after this long is looked up, and again this much later if still silent.
const UNHEARD_FIRST: Duration = Duration::from_secs(3);
const UNHEARD_AGAIN: Duration = Duration::from_secs(10);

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
    /// Limit price shown in a basket preview; 0 = taken from the market at send.
    pub price: f64,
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

/// What a live update said about an order, for the broker books on screen.
#[derive(Clone, Debug, Serialize)]
pub struct Pushed {
    pub order_id: String,
    pub status: String,
    pub filled: i64,
    pub avg_price: f64,
    pub time: String,
    pub symbol: String,
    pub exchange: String,
    pub product: String,
    pub side: String,
    pub order_type: String,
    pub quantity: i64,
    pub price: f64,
    pub message: String,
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
    /// Cancels and resizes of target / stop-loss orders not yet confirmed, by (order id, new quantity).
    pub(crate) settling: Mutex<HashMap<(i64, i64), Instant>>,
    /// Best five buy and sell levels per "exchange type|token", and which contracts a basket asked for.
    pub depth: Mutex<HashMap<String, crate::feed::Depth>>,
    pub watching: Mutex<HashMap<(u8, String), Instant>>,
    /// Signalled when a fill arrives, so its stop-loss is placed at once.
    pub changed: tokio::sync::Notify,
    /// Signalled on every live price, for the stop-loss guard.
    pub priced: tokio::sync::Notify,
    /// Contracts ("exchange type|token") priced since the stop-loss guard last looked.
    pub(crate) ticked: Mutex<HashSet<String>>,
    pub(crate) guard: Mutex<HashMap<i64, crate::guard::Watch>>,
    /// Signalled on a live order update, to compare that account with the broker.
    pub resync: tokio::sync::Notify,
    pub(crate) synced: Mutex<crate::sync::Synced>,
    /// The last state each order was pushed in over the live stream, by (account, broker order id).
    pushed: Mutex<BTreeMap<(i64, String), Pushed>>,
    /// Orders of streamed accounts with no message yet, by order id: when to ask the order book about them.
    unheard: Mutex<HashMap<i64, Instant>>,
    /// Accounts with a positions read already on its way after a fill.
    filled_reading: Mutex<HashSet<i64>>,
    /// Orders with a cancel on its way.
    cancelling: Mutex<HashSet<i64>>,
    settle_busy: std::sync::atomic::AtomicBool,
    pub(crate) funds: Mutex<HashMap<crate::funds::Pool, crate::funds::Funds>>,
    pub(crate) funds_reading: Mutex<HashSet<i64>>,
    /// Cancels pressed today: (batch, or all of them; the newest order there was).
    halts: Mutex<Vec<(Option<String>, i64)>>,
    /// Every how many seconds each account's margin is read at the moment.
    pub(crate) margin_turns: std::sync::atomic::AtomicU64,
    /// When the screen last asked for news; none until it has.
    pub screen_seen: Mutex<Option<Instant>>,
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

/// Marks an order as sent by this app: a kind letter, "TE", then random hex. 19 characters: Angel One wants under 20.
pub const APP_MARK: &str = "TE";
pub(crate) fn new_tag(kind: char) -> String {
    format!("{kind}{APP_MARK}{}", &uuid::Uuid::new_v4().simple().to_string()[..16])
}
pub(crate) fn app_tag(tag: &str) -> bool { (19..=20).contains(&tag.len()) && tag.get(1..3) == Some(APP_MARK) }

pub(crate) fn row(t: &Ticket, i: &Instrument, a: &Account, batch: &str, line: &PlanLine, quantity: i64) -> OrderRow {
    OrderRow {
        id: 0, batch: batch.into(), account_id: a.id, account: a.name.clone(),
        tag: new_tag('t'),
        broker_order_id: String::new(), exchange: i.exchange.clone(), symbol: line.symbol.clone(), token: line.token.clone(),
        instrument_id: i.id.clone(), display: i.display.clone(), qty_per_lot: line.qty_per_lot,
        role: String::new(), parent_tag: String::new(), sl_rule: String::new(), outside: 0,
        side: line.side.clone(), product: t.product.clone(), order_type: t.order_type.clone(), quantity,
        price: t.price, trigger_price: if t.order_type == "SL" { t.trigger_price } else { 0.0 },
        status: "SENDING".into(), filled: 0, avg_price: 0.0, message: String::new(), latency_ms: 0,
        created: now_stamp(),
    }
}

impl Engine {
    pub fn new(db: Db, brokers: Brokers) -> Arc<Self> {
        Arc::new(Self { holdings: Default::default(), reading: Default::default(), db, brokers, angel_commodity: false, plans: Default::default(), baskets: Default::default(), protecting: Default::default(), settling: Default::default(),
            changed: Default::default(), polling: Default::default(),
            ltp: Default::default(), depth: Default::default(), watching: Default::default(), order_streams: Default::default(), prices_live: Default::default(), priced: Default::default(), ticked: Default::default(), guard: Default::default(), resync: Default::default(), synced: Default::default(), pushed: Default::default(), unheard: Default::default(), filled_reading: Default::default(), cancelling: Default::default(), settle_busy: Default::default(), funds: Default::default(), funds_reading: Default::default(), halts: Default::default(), margin_turns: Default::default(), screen_seen: Default::default() })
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
                // Cancelled while it was waiting for its turn: it never leaves.
                if engine.halted(&o) {
                    o.status = "CANCELLED".into();
                    o.message = "not sent: cancelled first".into();
                    if let Err(e) = engine.db.save_sent(&o).await { tracing::error!("could not save order {}: {e}", o.tag); }
                    return o;
                }
                let start = Instant::now();
                let mut result = match slot {
                    Ok(()) => engine.brokers.place(&a, &o).await,
                    Err(e) => Err(PlaceError::Rejected(e.to_string())),
                };
                // Turned away for asking too fast (another program may share the client): once more, a second later.
                if matches!(&result, Err(PlaceError::Rejected(m)) if rate_limited(m)) {
                    tokio::time::sleep(Duration::from_millis(1100)).await;
                    if engine.brokers.limits.acquire(&a.broker, a.id, Api::Order).await.is_ok() { result = engine.brokers.place(&a, &o).await; }
                }
                match result {
                    Ok(id) => { o.broker_order_id = id; o.status = "PLACED".into(); }
                    Err(PlaceError::Rejected(m)) => { o.status = "REJECTED".into(); o.message = m; }
                    Err(PlaceError::Unknown(m)) => { o.status = "UNKNOWN".into(); o.message = m; }
                }
                o.latency_ms = start.elapsed().as_millis() as i64;
                if let Err(e) = engine.db.save_sent(&o).await { tracing::error!("could not save order {}: {e}", o.tag); }
                // Cancel was pressed while this one was on its way: the cancel could not see it, so it is done now.
                if o.status == "PLACED" && engine.halted(&o) {
                    let cancelled = match engine.brokers.limits.acquire_urgent(&a.broker, a.id).await {
                        Ok(()) => engine.brokers.cancel(&a, &o).await,
                        Err(e) => Err(e),
                    };
                    let note = match cancelled { Ok(()) => CANCEL_SENT.to_string(), Err(e) => format!("Cancel failed: {e}") };
                    if let Err(e) = engine.db.set_message(o.id, &note) { tracing::error!("could not save order {}: {e}", o.tag); }
                    engine.changed.notify_one();
                }
                o
            })
        });
        join_all(tasks).await.into_iter().filter_map(Result::ok).collect()
    }

    /// True for an order recorded before a cancel that covers it. Stop-losses and targets are never held back.
    fn halted(&self, o: &OrderRow) -> bool {
        o.role != "SL" && o.role != "TGT"
            && self.halts.lock().unwrap().iter().any(|(batch, newest)| o.id <= *newest && batch.as_ref().is_none_or(|b| *b == o.batch))
    }

    pub fn note_pushed(&self, account_id: i64, u: &BrokerOrder) {
        let new = Pushed { order_id: u.order_id.clone(), status: u.status.clone(), filled: u.filled, avg_price: u.avg_price, time: u.time.clone(),
            symbol: u.symbol.clone(), exchange: u.exchange.clone(), product: u.product.clone(), side: u.side.clone(), order_type: u.order_type.clone(),
            quantity: u.quantity, price: u.price, message: u.message.clone() };
        let mut all = self.pushed.lock().unwrap();
        let old = all.entry((account_id, u.order_id.clone())).or_insert_with(|| new.clone());
        // A finished order stays finished, whatever order the messages arrive in.
        if !FINAL.contains(&old.status.as_str()) { *old = new; }
    }

    pub fn pushed_for(&self, account_id: i64) -> Vec<Pushed> {
        self.pushed.lock().unwrap().range((account_id, String::new())..(account_id + 1, String::new())).map(|(_, v)| v.clone()).collect()
    }

    /// A broker's order book can be a moment behind its own live update, and must not bring a finished order back.
    pub fn overlay(&self, account_id: i64, rows: &mut [crate::broker::BookRow]) {
        let all = self.pushed.lock().unwrap();
        for row in rows {
            let Some(p) = all.get(&(account_id, row.order_id.clone())) else { continue };
            if FINAL.contains(&p.status.as_str()) && !FINAL.contains(&row.status.as_str()) {
                row.status = p.status.clone();
                if p.filled > row.filled { (row.filled, row.avg_price) = (p.filled, p.avg_price); }
            }
        }
    }

    /// One account's new entries: checked against the margin held in memory, so nothing waits on the broker;
    /// then the buys (hedges) go, and after them the sells. `need` is None for exits.
    pub(crate) async fn margin_then_dispatch(self: &Arc<Self>, need: Option<(crate::funds::Pool, f64)>, mut jobs: Vec<(Account, OrderRow)>) -> Vec<OrderRow> {
        if let Some((pool, required)) = need {
            if let Some((a, _)) = jobs.first() { self.refresh_if_stale(a, pool).await; }
            if let Err(e) = self.take_margin(pool, required) {
                for (_, o) in &mut jobs {
                    o.status = "REJECTED".into();
                    o.message = format!("not sent: {e}");
                    if let Err(e) = self.db.save_sent(o).await { tracing::error!("could not save order {}: {e}", o.tag); }
                }
                return jobs.into_iter().map(|j| j.1).collect();
            }
        }
        let account = jobs.first().map(|j| j.0.clone());
        let (buys, sells): (Vec<_>, Vec<_>) = jobs.into_iter().partition(|j| j.1.side == "BUY");
        let hedged = !buys.is_empty() && !sells.is_empty();
        let mut out = self.dispatch(buys).await;
        // A sell sent before its hedge has filled can be refused for margin, leaving half a basket.
        let ready = match &account { Some(a) if hedged => self.hedge_filled(a, &out).await, _ => Ok(()) };
        match ready {
            Ok(()) => out.extend(self.dispatch(sells).await),
            Err(why) => {
                for (_, mut o) in sells {
                    o.status = "REJECTED".into();
                    o.message = format!("not sent: {why}");
                    if let Err(e) = self.db.save_sent(&o).await { tracing::error!("could not save order {}: {e}", o.tag); }
                    out.push(o);
                }
                if let Some(a) = &account { self.cancel_unfilled(a, &out).await; }
            }
        }
        if let Some(a) = account { self.funds_soon(a); }
        out
    }

    /// Waits until every bought leg has filled, woken by each order update.
    async fn hedge_filled(&self, a: &Account, buys: &[OrderRow]) -> Result<(), &'static str> {
        let ids: Vec<i64> = buys.iter().map(|o| o.id).collect();
        let mut revs = self.db.revisions();
        let deadline = Instant::now() + HEDGE_WAIT;
        loop {
            revs.borrow_and_update();
            let now = self.db.orders_by_id(&ids).map_err(|_| "the hedge could not be checked")?;
            if now.iter().any(|o| o.side == "BUY" && ["REJECTED", "CANCELLED", "UNKNOWN"].contains(&o.status.as_str())) { return Err("the hedge was not accepted"); }
            if now.iter().all(|o| o.filled >= o.quantity) { return Ok(()); }
            if Instant::now() >= deadline { return Err("the hedge did not fill in 5 seconds"); }
            // Without a live stream the order book has to be asked.
            if !self.order_streams.lock().unwrap().contains(&a.id) { let _ = self.refresh_account(a).await; }
            let _ = tokio::time::timeout(Duration::from_millis(200), revs.changed()).await;
        }
    }

    /// A basket that is given up leaves no hedge order waiting to fill later.
    async fn cancel_unfilled(&self, a: &Account, orders: &[OrderRow]) {
        for o in orders.iter().filter(|o| o.side == "BUY" && !o.broker_order_id.is_empty()) {
            if self.brokers.limits.acquire_urgent(&a.broker, a.id).await.is_err() { continue; }
            if let Err(e) = self.brokers.cancel(a, o).await { tracing::warn!("{} {}: could not cancel the unfilled hedge: {e}", a.name, o.symbol); }
        }
        self.changed.notify_one();
    }

    pub(crate) fn check_live(&self, a: &Account, i: &Instrument, fresh: bool) -> Result<()> {
        if a.broker == "fake" { return Ok(()); }
        if !self.brokers.is_live() { bail!("live trading is off"); }
        if !fresh { bail!("today's instrument list is not loaded"); }
        if a.broker == "angel" && ["MCX", "NCDEX", "NCO"].contains(&i.exchange.as_str()) && !self.angel_commodity {
            bail!("Angel One commodity orders are off until tested (ANGEL_COMMODITY=true)");
        }
        Ok(())
    }

    async fn plan_line(&self, t: &Ticket, i: &Instrument, fresh: bool, a: &Account) -> PlanLine {
        let mut line = PlanLine { account_id: a.id, account: a.name.clone(), side: t.side.clone(), price: t.price, lots: 0,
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
        if t.exit {
            self.brokers.verify_ip(a).await?;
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
            let ask = || async { tokio::try_join!(self.brokers.verify_ip(a),
                self.funds_for_preview(a, &i.exchange), self.brokers.required_margin(a, &probe)) };
            let (_, available, required) = match ask().await {
                Err(e) if rate_limited(&e.to_string()) => { tokio::time::sleep(Duration::from_millis(1100)).await; ask().await? }
                reply => reply?,
            };
            (line.available, line.required) = (available, required);
            if line.required > self.usable(line.available) { bail!("not enough margin"); }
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
        let mut per_account = Vec::new();
        for line in lines.iter().filter(|l| l.skip_reason.is_empty()) {
            let Some(a) = accounts.iter().find(|a| a.id == line.account_id && a.enabled) else { continue };
            let need = (!ticket.exit).then_some(((a.id, instrument.exchange == "MCX"), line.required));
            let jobs: Vec<(Account, OrderRow)> = line.slices.iter().map(|&q| (a.clone(), row(&ticket, &instrument, a, plan_id, line, q))).collect();
            per_account.push((need, jobs));
        }
        self.db.insert_orders(per_account.iter_mut().flat_map(|p| p.1.iter_mut()).map(|j| &mut j.1)).await?; // recorded before anything leaves the server
        Ok(join_all(per_account.into_iter().map(|(need, jobs)| self.margin_then_dispatch(need, jobs))).await.into_iter().flatten().collect())
    }

    /// A broker's live update or order book line. Wakes the stop-loss placer if something moved.
    pub async fn apply_update(&self, account_id: i64, update: &BrokerOrder) -> Result<()> {
        if self.db.apply(account_id, update).await? {
            self.changed.notify_one();
        }
        Ok(())
    }

    async fn refresh_account(&self, a: &Account) -> Result<()> {
        for update in self.brokers.order_book(a).await? {
            self.apply_update(a.id, &update).await?;
        }
        Ok(())
    }

    /// Accounts whose order book has to be asked. With the live stream connected the messages say everything,
    /// so only an order that has had no message at all is looked up: a missed fill would leave no stop-loss.
    fn accounts_with_open_orders(&self) -> Result<Vec<Account>> {
        let streamed = self.order_streams.lock().unwrap().clone();
        let now = Instant::now();
        let mut wanted: HashSet<i64> = HashSet::new();
        let mut quiet = Vec::new();
        self.db.scan(|orders| {
            let mut unheard = self.unheard.lock().unwrap();
            for o in orders.filter(|o| !FINAL.contains(&o.status.as_str())) {
                if !streamed.contains(&o.account_id) { wanted.insert(o.account_id); continue; }
                if o.status != "PLACED" && o.status != "UNKNOWN" && o.message != CANCEL_SENT { continue; }
                let due = unheard.entry(o.id).or_insert(now + UNHEARD_FIRST);
                if now >= *due {
                    *due = now + UNHEARD_AGAIN;
                    wanted.insert(o.account_id);
                    quiet.push(format!("{} {}", o.account, o.symbol));
                }
            }
        });
        for order in quiet { tracing::warn!("{order}: no live update for this order, reading the order book"); }
        if wanted.is_empty() { return Ok(Vec::new()); }
        Ok(self.db.accounts()?.into_iter().filter(|a| a.logged_in() && wanted.contains(&a.id)).collect())
    }

    /// Positions of one account, shortly after a fill. Fills that arrive together are read once.
    pub fn positions_after_fill(self: &Arc<Self>, a: Account) {
        if !self.filled_reading.lock().unwrap().insert(a.id) { return; }
        let engine = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(700)).await;
            engine.filled_reading.lock().unwrap().remove(&a.id); // a later fill asks again
            let result = engine.brokers.positions(&a).await;
            engine.store_positions(a.id, result);
        });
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

    pub(crate) fn store_positions(&self, account_id: i64, result: Result<Vec<Position>>) {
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
        let mut looked = Instant::now();
        // Accounts with a change not yet checked for a target / stop-loss update.
        let mut unsettled: HashSet<i64> = HashSet::new();
        loop {
            tokio::select! {
                _ = self.changed.notified() => {}
                _ = tick.tick() => {
                    if let Err(e) = self.poll_in_background() { tracing::error!("watch failed: {e:#}"); }
                }
            }
            // Only what moved is gone through; now and then, everyone.
            let changed = self.db.take_changed_accounts();
            let full = looked.elapsed() >= FULL_PASS;
            if full { looked = Instant::now(); }
            if changed.is_empty() && !full && unsettled.is_empty() { continue; }
            unsettled.extend(&changed);
            // Sending runs on its own, so later fills are not stuck behind it.
            if full || !changed.is_empty() {
                let engine = self.clone();
                match engine.stops_needed((!full).then_some(&changed)).await {
                    Ok(jobs) if !jobs.is_empty() => { tokio::spawn(async move { engine.dispatch(jobs).await }); }
                    Ok(_) => {}
                    Err(e) => tracing::error!("stop-loss check failed: {e:#}"),
                }
            }
            // One at a time; what arrives meanwhile is kept for the next one.
            if self.settle_busy.swap(true, std::sync::atomic::Ordering::SeqCst) { continue; }
            let (engine, some) = (self.clone(), std::mem::take(&mut unsettled));
            tokio::spawn(async move {
                if let Err(e) = engine.settle((!full).then_some(&some)).await { tracing::error!("target / stop-loss check failed: {e:#}"); }
                engine.settle_busy.store(false, std::sync::atomic::Ordering::SeqCst);
                engine.changed.notify_one();
            });
        }
    }

    /// Cancel (price = None) or re-price every unfinished order, optionally limited to one batch.
    /// Stop-losses and targets are left alone unless `stops` is set, so "cancel all" never strips protection.
    pub async fn bulk(&self, batch: Option<&str>, price: Option<(f64, f64)>, stops: bool) -> Result<Vec<String>> {
        // First, so that nothing still waiting for its turn goes out while the rest is being cancelled.
        if price.is_none() {
            let newest = self.db.scan(|orders| orders.map(|o| o.id).max()).unwrap_or(0);
            self.halts.lock().unwrap().push((batch.map(str::to_string), newest));
        }
        let mut errors = self.refresh().await?;
        let accounts = self.db.accounts()?;
        let open: Vec<OrderRow> = self.db.orders()?.into_iter().filter(|o| {
            batch.is_none_or(|b| b == o.batch) && (stops || (o.role != "SL" && o.role != "TGT")) && !FINAL.contains(&o.status.as_str()) && !o.broker_order_id.is_empty()
        }).collect();
        // Every order goes to its broker at the same time; only the broker's rate limit spaces them.
        let results = join_all(open.iter().filter_map(|o| accounts.iter().find(|a| a.id == o.account_id).map(|a| (a, o))).map(|(a, o)| async move {
            // A second click while the first cancel is still going out must not send it again.
            if price.is_none() && !self.cancelling.lock().unwrap().insert(o.id) { return None; }
            if price.is_none() { let _ = self.db.set_message(o.id, "Cancelling..."); }
            let result = async {
                match price {
                    None => {
                        self.brokers.limits.acquire_urgent(&a.broker, a.id).await?;
                        self.brokers.cancel(a, o).await
                    }
                    Some((p, trigger)) => {
                        self.brokers.limits.acquire(&a.broker, a.id, Api::Order).await?;
                        let mut changed = o.clone();
                        changed.price = p;
                        if o.order_type == "SL" { changed.trigger_price = trigger; }
                        self.brokers.modify(a, &changed).await?;
                        self.db.set_prices(changed.id, changed.price, changed.trigger_price)
                    }
                }
            }.await;
            if price.is_none() {
                self.cancelling.lock().unwrap().remove(&o.id);
                let _ = self.db.set_message(o.id, &match &result { Ok(()) => CANCEL_SENT.to_string(), Err(e) => format!("Cancel failed: {e}") });
            }
            result.err().map(|e| format!("{} {}: {e}", a.name, o.symbol))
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
    fn a_login_the_broker_has_ended_is_marked_logged_out() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(1, "fake", "", "")).unwrap();
        engine.db.set_session(id, "old").unwrap();
        let old = engine.db.account(id).unwrap();
        // A late refusal of an earlier session does not end the new one.
        engine.db.set_session(id, "new").unwrap();
        engine.brokers.session_over(&old);
        engine.drop_ended_sessions();
        assert!(engine.db.account(id).unwrap().logged_in());
        let now = engine.db.account(id).unwrap();
        engine.brokers.session_over(&now);
        engine.drop_ended_sessions();
        assert!(!engine.db.account(id).unwrap().logged_in());
    }

    fn sell_specs(legs: &[Instrument]) -> Vec<LegSpec> {
        legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 1, side: "SELL".into(), price: 100.0, market: false, max_slip: 0.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 0.0 }).collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancel_all_also_stops_orders_still_waiting_for_their_turn() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(1, "fake", "", "")).unwrap();
        engine.db.set_session(id, "fake-session").unwrap();
        // Twelve orders for one client: eight go now, four wait a second for the broker's limit.
        let legs: Vec<Instrument> = (1..=12).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: sell_specs(&legs), account_ids: vec![id] }, legs, true).await.unwrap();
        let sender = engine.clone();
        let sending = tokio::spawn(async move { sender.send_basket(&plan).await.unwrap() });
        tokio::time::sleep(Duration::from_millis(400)).await;
        engine.bulk(None, None, false).await.unwrap();
        let sent = sending.await.unwrap();
        let stopped = sent.iter().filter(|o| o.broker_order_id.is_empty() && o.message.contains("cancelled")).count();
        assert_eq!((sent.len(), stopped), (12, 4), "{sent:?}");
    }

    #[tokio::test]
    async fn an_open_position_on_a_logged_out_account_raises_an_alert() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(1, "fake", "", "")).unwrap();
        engine.db.set_session(id, "fake-session").unwrap();
        let legs = vec![option("NFO:1", "OPT1")];
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: sell_specs(&legs), account_ids: vec![id] }, legs, true).await.unwrap();
        engine.send_basket(&plan).await.unwrap();
        assert!(engine.login_alerts(&engine.db.orders().unwrap()).is_empty(), "logged in");
        engine.db.set_session(id, "").unwrap();
        let alerts = engine.login_alerts(&engine.db.orders().unwrap());
        assert!(alerts.len() == 1 && alerts[0].urgent && alerts[0].message.starts_with("NOT LOGGED IN"), "{alerts:?}");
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
        // No proxy is fine when the static IP is the server's own; a proxy without its static IP is not.
        let mut own = account(2, "angel", "10.0.0.2", "");
        own.proxy_url.clear();
        assert!(crate::db::check_login_rule(&existing, &own).is_ok() && crate::db::can_trade(&own));
        let mut half = account(2, "angel", "10.0.0.2", "");
        half.static_ip.clear();
        assert!(crate::db::check_login_rule(&existing, &half).is_err());
        assert!(check_ip_rule(&[own.clone()], &Account { client_id: "ID3".into(), ..own }).is_err(), "one IP, one client unless family");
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
    fn accounts_are_copied_to_parquet_and_come_back() {
        let dir = std::env::temp_dir().join(format!("te-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("trade.db");
        let open = |key: u8| Db::open(path.to_str().unwrap(), &[key; 32]).unwrap();
        let file = dir.join("accounts.parquet");
        let db = open(7);
        let first = db.add_account(&account(1, "zerodha", "10.0.0.1", "")).unwrap();
        let second = db.add_account(&account(2, "fake", "", "")).unwrap();
        db.edit_account(first, |a| { a.name = "renamed".into(); a.creds.pin = "zq91-pin".into(); Ok(()) }).unwrap();
        assert_eq!(crate::store::read(&file).unwrap().iter().map(|a| a.name.clone()).collect::<Vec<_>>(), vec!["renamed".to_string(), "c2".to_string()]);
        let bytes = std::fs::read(&file).unwrap();
        assert!(!bytes.windows(8).any(|w| w == b"zq91-pin"), "secrets stay encrypted");
        drop(db);
        for name in ["trade.db", "trade.db-wal", "trade.db-shm"] { let _ = std::fs::remove_file(dir.join(name)); }
        let db = open(7);
        let back = db.accounts().unwrap();
        assert_eq!(back.iter().map(|a| a.id).collect::<Vec<_>>(), vec![first, second]);
        assert_eq!((back[0].name.as_str(), back[0].creds.pin.as_str()), ("renamed", "zq91-pin"));
        db.delete_account(second).unwrap();
        db.delete_account(first).unwrap();
        assert!(crate::store::read(&file).unwrap().is_empty(), "deleting is reflected too");
        // With the wrong key the file is left as it is.
        db.add_account(&account(3, "fake", "", "")).unwrap();
        drop(db);
        for name in ["trade.db", "trade.db-wal", "trade.db-shm"] { let _ = std::fs::remove_file(dir.join(name)); }
        assert!(open(9).accounts().unwrap().is_empty());
        assert_eq!(crate::store::read(&file).unwrap().len(), 1);
        std::fs::remove_dir_all(dir).unwrap();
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
        let rule = |mode, value| SlRule { mode, value, gap: 5.0, tick: 500_000, target_mode: SlMode::Percent, target_value: 0.0, long: false, feed: String::new() };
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
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 2, side: "SELL".into(), price: 100.0, market: false, max_slip: 0.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 0.0 }).collect();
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

    #[test]
    fn target_prices_round_down_to_the_tick() {
        let rule = |target_mode, target_value| SlRule { mode: SlMode::Percent, value: 30.0, gap: 5.0, tick: 500_000, target_mode, target_value, long: false, feed: String::new() };
        assert_eq!(target_price(&rule(SlMode::Percent, 25.0), 100.0), Some(75.0));
        assert_eq!(target_price(&rule(SlMode::Percent, 20.0), 10.15), Some(8.1));
        assert_eq!(target_price(&rule(SlMode::Points, 3.0), 10.0), Some(7.0));
        assert_eq!(target_price(&rule(SlMode::Price, 8.0), 10.0), Some(8.0));
        assert_eq!(target_price(&rule(SlMode::Percent, 0.0), 10.0), None);
    }

    #[test]
    fn market_price_reaches_the_size_but_not_past_the_limit() {
        let depth = crate::feed::Depth { bids: vec![(9.95, 65), (9.9, 130), (9.0, 1000)], asks: vec![(10.05, 65), (10.1, 500)], at: Instant::now() };
        let tick = 500_000; // 0.05
        assert_eq!(market_price(false, &depth, 65, None, 1.0, 0.0, tick), Some(9.9), "one tick past the best bid");
        assert_eq!(market_price(false, &depth, 150, None, 1.0, 0.0, tick), Some(9.85), "walks to the level that holds the size");
        assert_eq!(market_price(false, &depth, 500, None, 0.25, 0.0, tick), Some(9.7), "stops at the slippage limit");
        assert_eq!(market_price(false, &depth, 500, None, 5.0, 9.8, tick), Some(9.8), "never below the user's price");
        assert_eq!(market_price(true, &depth, 500, None, 1.0, 0.0, tick), Some(10.15));
    }

    #[tokio::test]
    async fn buy_and_sell_legs_priced_from_depth() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(1, "fake", "", "")).unwrap();
        engine.db.set_session(id, "fake-session").unwrap();
        let legs: Vec<Instrument> = (1..=2).map(|n| Instrument {
            angel: Some(Leg { symbol: format!("OPT{n}"), token: n.to_string(), qty_per_lot: 65 }),
            ..option(&format!("NFO:{n}"), &format!("OPT{n}")) }).collect();
        for n in 1..=2 {
            engine.depth.lock().unwrap().insert(format!("2|{n}"), crate::feed::Depth { bids: vec![(10.0, 100_000)], asks: vec![(10.5, 100_000)], at: Instant::now() });
        }
        let specs = legs.iter().zip(["SELL", "BUY"]).map(|(i, side)| LegSpec { instrument_id: i.id.clone(), lots: 1, side: side.into(), price: 0.0,
            market: true, max_slip: 1.0, sl_mode: SlMode::Points, sl_value: 2.0, sl_gap: 1.0, target_mode: SlMode::Points, target_value: 3.0 }).collect();
        let (plan, lines) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: vec![id] }, legs, true).await.unwrap();
        assert!(lines[0].skip_reason.is_empty(), "{lines:?}");
        let sent = engine.send_basket(&plan).await.unwrap();
        assert_eq!(sent.iter().map(|o| (o.side.as_str(), o.price)).collect::<Vec<_>>(), vec![("BUY", 10.55), ("SELL", 9.95)], "buys leave first");
        engine.watch_once().await.unwrap();
        let all = engine.db.orders().unwrap();
        let exit = |role: &str, symbol: &str| { let o = all.iter().find(|o| o.role == role && o.symbol == symbol).unwrap(); (o.side.clone(), o.trigger_price, o.price) };
        assert_eq!(exit("SL", "OPT2"), ("SELL".into(), 8.55, 7.55), "the stop-loss of a buy is below it");
        assert_eq!(exit("TGT", "OPT2"), ("SELL".into(), 0.0, 13.55));
        assert_eq!(exit("SL", "OPT1"), ("BUY".into(), 11.95, 12.95));
        assert_eq!(exit("TGT", "OPT1"), ("BUY".into(), 0.0, 6.95));
    }

    #[tokio::test]
    async fn an_account_short_of_margin_is_left_out_of_the_whole_basket() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in [1, 25] { // the second test account has next to no funds
            let id = engine.db.add_account(&account(n, "fake", "", "")).unwrap();
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let legs: Vec<Instrument> = (1..=2).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().zip(["SELL", "BUY"]).map(|(i, side)| LegSpec { instrument_id: i.id.clone(), lots: 2, side: side.into(), price: 100.0, market: false, max_slip: 0.0,
            sl_mode: SlMode::Percent, sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 0.0 }).collect();
        let (plan, lines) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: ids.clone() }, legs, true).await.unwrap();
        assert_eq!(lines.iter().map(|l| l.skip_reason.as_str()).collect::<Vec<_>>(), vec!["", "not enough margin for the whole basket"]);
        let sent = engine.send_basket(&plan).await.unwrap();
        assert_eq!(sent.len(), 2);
        assert!(sent.iter().all(|o| o.account_id == ids[0] && o.status != "REJECTED"), "{sent:?}");
    }

    /// A basket of two sells at 100 with stops at trigger 130 / limit 135, already filled and protected.
    async fn protected(names: &[&str], target: f64) -> Arc<Engine> {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for (n, name) in names.iter().enumerate() {
            let id = engine.db.add_account(&Account { name: (*name).into(), ..account(n as i64 + 1, "fake", "", "") }).unwrap();
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let legs: Vec<Instrument> = (1..=2).map(|n| Instrument {
            angel: Some(Leg { symbol: format!("OPT{n}"), token: n.to_string(), qty_per_lot: 65 }),
            ..option(&format!("NFO:{n}"), &format!("OPT{n}")) }).collect();
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 2, side: "SELL".into(), price: 100.0, market: false, max_slip: 0.0,
            sl_mode: SlMode::Percent, sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: target }).collect();
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: ids }, legs, true).await.unwrap();
        engine.send_basket(&plan).await.unwrap();
        engine.watch_once().await.unwrap();
        engine.prices_live.store(true, std::sync::atomic::Ordering::Relaxed);
        engine
    }

    fn price(engine: &Engine, token: u8, ltp: f64, ask: f64) {
        let key = format!("2|{token}");
        engine.depth.lock().unwrap().insert(key.clone(), crate::feed::Depth { bids: vec![(ask - 0.5, 1000)], asks: vec![(ask, 1000)], at: Instant::now() });
        engine.ltp.lock().unwrap().insert(key, ltp);
    }

    fn same_on_disk(engine: &Engine) {
        assert_eq!(format!("{:?}", engine.db.orders().unwrap()), format!("{:?}", engine.db.orders_on_disk()), "memory and disk differ");
    }

    async fn guard(engine: &Arc<Engine>) -> usize {
        let tasks = engine.guard_pass(&engine.db.exit_orders().unwrap()).unwrap();
        let count = tasks.len();
        join_all(tasks).await;
        same_on_disk(engine);
        count
    }

    fn stop(engine: &Engine, account: &str, symbol: &str) -> OrderRow {
        engine.db.orders().unwrap().into_iter().find(|o| o.role == "SL" && o.symbol == symbol && o.account == account).unwrap()
    }

    #[tokio::test]
    async fn skipped_stop_loss_is_changed_to_market_at_once() {
        let engine = protected(&["a"], 25.0).await;
        price(&engine, 1, 131.0, 134.0); // triggered, but sellers are still inside the limit
        price(&engine, 2, 100.0, 150.0); // wide spread, price never reached the trigger
        assert_eq!(guard(&engine).await, 0);
        price(&engine, 1, 136.0, 137.0);
        assert_eq!(guard(&engine).await, 1);
        let sl = stop(&engine, "a", "OPT1");
        assert_eq!((sl.order_type.as_str(), sl.price, sl.quantity), ("MARKET", 0.0, 260));
        engine.watch_once().await.unwrap();
        engine.watch_once().await.unwrap();
        let all = engine.db.orders().unwrap();
        let of = |role: &str, symbol: &str| all.iter().find(|o| o.role == role && o.symbol == symbol).unwrap().status.clone();
        assert_eq!((of("SL", "OPT1"), of("TGT", "OPT1")), ("COMPLETE".to_string(), "CANCELLED".to_string()));
        assert_eq!(of("SL", "OPT2"), "TRIGGER PENDING", "the other leg is untouched");
        assert_eq!(all.iter().filter(|o| o.role == "SL").count(), 2, "no second stop-loss order");
        assert_eq!(guard(&engine).await, 0, "a filled stop is left alone");
    }

    #[tokio::test]
    async fn market_order_covers_only_what_the_target_left() {
        let engine = protected(&["a"], 25.0).await;
        let target = engine.db.orders().unwrap().into_iter().find(|o| o.role == "TGT" && o.symbol == "OPT1").unwrap();
        let account = engine.db.accounts().unwrap().remove(0);
        engine.apply_update(account.id, &filled(&target, 65, "OPEN")).await.unwrap();
        price(&engine, 1, 140.0, 141.0);
        let due = engine.guard_pass(&engine.db.exit_orders().unwrap()).unwrap();
        join_all(due).await;
        engine.watch_once().await.unwrap();
        assert_eq!(stop(&engine, "a", "OPT1").filled, 195, "260 less the 65 the target bought");
    }

    #[tokio::test]
    async fn triggered_and_unfilled_is_changed_even_without_a_price_and_a_refusal_is_shown() {
        let engine = protected(&["a", "stuck"], 0.0).await;
        engine.prices_live.store(false, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(guard(&engine).await, 0);
        for name in ["a", "stuck"] {
            let sl = stop(&engine, name, "OPT1");
            engine.apply_update(sl.account_id, &filled(&sl, 0, "OPEN")).await.unwrap();
        }
        assert_eq!(guard(&engine).await, 0, "a moment to fill by itself when only the broker says so");
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(guard(&engine).await, 2);
        assert_eq!(stop(&engine, "a", "OPT1").order_type, "MARKET");
        assert_eq!(stop(&engine, "stuck", "OPT1").order_type, "SL", "not marked changed if the broker refused");
        let alerts = engine.guard_alerts(&engine.db.orders().unwrap());
        assert!(alerts.iter().any(|a| a.account == "stuck" && a.urgent && a.message.contains("FAILED")), "{alerts:?}");
        assert_eq!(guard(&engine).await, 0, "not hammered");
        tokio::time::sleep(Duration::from_millis(600)).await;
        let done = stop(&engine, "a", "OPT1");
        engine.apply_update(done.account_id, &filled(&done, done.quantity, "COMPLETE")).await.unwrap();
        assert_eq!(guard(&engine).await, 1, "tried again only where it is still open");
    }

    #[test]
    fn stop_of_a_buy_is_skipped_below_its_limit() {
        let depth = crate::feed::Depth { bids: vec![(7.0, 65)], asks: vec![(7.2, 65)], at: Instant::now() };
        assert!(crate::guard::skipped(false, 8.5, 7.5, 7.1, &depth));
        assert!(!crate::guard::skipped(false, 8.5, 6.5, 7.1, &depth), "buyers still at the limit or better");
        assert!(!crate::guard::skipped(false, 7.0, 7.5, 9.0, &depth), "trigger not reached");
    }

    #[tokio::test]
    async fn the_orders_in_memory_are_those_on_disk_after_a_whole_day_of_changes() {
        let engine = protected(&["a", "b", "c"], 25.0).await;
        same_on_disk(&engine);
        let sl = stop(&engine, "a", "OPT1");
        engine.apply_update(sl.account_id, &filled(&sl, 65, "OPEN")).await.unwrap();
        engine.db.set_prices(sl.id, 140.0, 135.0).unwrap();
        engine.db.set_message(sl.id, "note").unwrap();
        engine.db.changed_to_market(stop(&engine, "b", "OPT2").id).unwrap();
        engine.watch_once().await.unwrap();
        engine.bulk(None, None, false).await.unwrap();
        same_on_disk(&engine);
        assert!(engine.db.take_changed_accounts().len() >= 2);
        assert!(engine.db.take_changed_accounts().is_empty(), "told once");
        let one = engine.db.orders_for(sl.account_id);
        assert!(!one.is_empty() && one.iter().all(|o| o.account_id == sl.account_id) && one.windows(2).all(|w| w[0].id > w[1].id));
    }

#[tokio::test(flavor = "multi_thread")]
    async fn the_running_watcher_covers_and_settles_the_accounts_that_change() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in 1..=3 {
            let id = engine.db.add_account(&account(n, "fake", "", "")).unwrap();
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let watcher = tokio::spawn(engine.clone().watch());
        let legs: Vec<Instrument> = (1..=2).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 1, side: "SELL".into(), price: 100.0, market: false, max_slip: 0.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 25.0 }).collect();
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: ids.clone() }, legs, true).await.unwrap();
        engine.send_basket(&plan).await.unwrap();
        let exits = |role: &str| engine.db.orders().unwrap().into_iter().filter(|o| o.role == role && !o.broker_order_id.is_empty()).count();
        let soon = |wanted: &dyn Fn() -> bool| { let until = Instant::now() + Duration::from_millis(1500); while !wanted() && Instant::now() < until { std::thread::sleep(Duration::from_millis(10)); } wanted() };
        assert!(soon(&|| exits("SL") == 6 && exits("TGT") == 6), "every account gets both, without anyone asking: {} {}", exits("SL"), exits("TGT"));
        // One account's target fills: its stop-loss alone is cancelled.
        let target = engine.db.orders_for(ids[1]).into_iter().find(|o| o.role == "TGT" && o.symbol == "OPT1").unwrap();
        engine.apply_update(ids[1], &filled(&target, target.quantity, "COMPLETE")).await.unwrap();
        let cancelled = || engine.db.orders().unwrap().into_iter().filter(|o| o.role == "SL" && o.status == "CANCELLED").map(|o| (o.account_id, o.symbol)).collect::<Vec<_>>();
        assert!(soon(&|| !cancelled().is_empty()), "cancelled by the watcher");
        assert_eq!(cancelled(), vec![(ids[1], "OPT1".to_string())]);
        same_on_disk(&engine);
        watcher.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_running_guard_acts_on_a_price_and_on_a_triggered_order() {
        let engine = protected(&["a", "b"], 25.0).await;
        let guarding = tokio::spawn(engine.clone().guard_stops());
        tokio::time::sleep(Duration::from_millis(200)).await;
        let soon = |wanted: &dyn Fn() -> bool, within: u64| {
            let until = Instant::now() + Duration::from_millis(within);
            while !wanted() && Instant::now() < until { std::thread::sleep(Duration::from_millis(5)); }
            wanted()
        };
        let kind = |account: &str, symbol: &str| stop(&engine, account, symbol).order_type;
        // A tick on contract 1 is enough; nothing else changes.
        price(&engine, 1, 140.0, 141.0);
        engine.ticked.lock().unwrap().insert("2|1".to_string());
        engine.priced.notify_one();
        assert!(soon(&|| kind("a", "OPT1") == "MARKET" && kind("b", "OPT1") == "MARKET", 600), "both accounts holding that contract");
        assert_eq!((kind("a", "OPT2"), kind("b", "OPT2")), ("SL".to_string(), "SL".to_string()), "another contract is untouched");
        // Triggered and unfilled, with no price for it: after a second's grace, from the timer alone.
        let sl = stop(&engine, "b", "OPT2");
        engine.apply_update(sl.account_id, &filled(&sl, 0, "OPEN")).await.unwrap();
        assert!(!soon(&|| kind("b", "OPT2") == "MARKET", 700), "not before the grace is over");
        assert!(soon(&|| kind("b", "OPT2") == "MARKET", 900), "and then at once");
        assert_eq!(kind("a", "OPT2"), "SL");
        same_on_disk(&engine);
        guarding.abort();
    }

        async fn compare(engine: &Arc<Engine>) -> Vec<OrderRow> {
        let account = engine.db.accounts().unwrap().remove(0);
        engine.sync_account(&account).await.unwrap();
        engine.watch_once().await.unwrap();
        same_on_disk(engine);
        engine.db.orders().unwrap()
    }

    fn entry(engine: &Engine, symbol: &str) -> OrderRow {
        engine.db.orders().unwrap().into_iter().find(|o| o.role == "ENTRY" && o.symbol == symbol).unwrap()
    }

    #[tokio::test]
    async fn leg_closed_at_the_broker_loses_its_stop_loss_and_target() {
        let engine = protected(&["a"], 25.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        let all = compare(&engine).await;
        assert!(all.iter().filter(|o| o.role == "SL" || o.role == "TGT").all(|o| alive_status(&o.status)), "nothing done at the broker");
        engine.brokers.fake_manual(account.id, &entry(&engine, "OPT1"), "BUY", 260);
        compare(&engine).await;
        let all = compare(&engine).await;
        let of = |role: &str, symbol: &str| all.iter().find(|o| o.role == role && o.symbol == symbol).unwrap().clone();
        assert_eq!((of("SL", "OPT1").status.as_str(), of("TGT", "OPT1").status.as_str(), of("ENTRY", "OPT1").outside), ("CANCELLED", "CANCELLED", 260));
        assert!(alive_status(&of("SL", "OPT2").status) && alive_status(&of("TGT", "OPT2").status), "the other leg keeps both");
        assert_eq!(all.iter().filter(|o| o.role == "SL").count(), 2, "no new stop-loss for a closed leg");
        assert!(alerts(&all).is_empty() && engine.sync_alerts().is_empty(), "{:?}", alerts(&all));
    }

    #[tokio::test]
    async fn part_closed_at_the_broker_shrinks_the_stop_loss() {
        let engine = protected(&["a"], 25.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        engine.brokers.fake_manual(account.id, &entry(&engine, "OPT1"), "BUY", 65);
        compare(&engine).await;
        let all = compare(&engine).await; // a second look must not take off more
        for role in ["SL", "TGT"] {
            let o = all.iter().find(|o| o.role == role && o.symbol == "OPT1").unwrap();
            assert_eq!((o.quantity, alive_status(&o.status)), (195, true), "{role}");
        }
        assert_eq!(all.iter().filter(|o| o.role == "SL").count(), 2);
    }

    #[tokio::test]
    async fn stop_loss_cancelled_by_the_user_then_squared_off_stops_warning() {
        let engine = protected(&["a"], 0.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        engine.brokers.cancel(&account, &stop(&engine, "a", "OPT1")).await.unwrap();
        let all = compare(&engine).await;
        assert!(alerts(&all).iter().any(|a| a.message.starts_with("NO STOP-LOSS")));
        engine.brokers.fake_manual(account.id, &entry(&engine, "OPT1"), "BUY", 260);
        let all = compare(&engine).await;
        assert!(alerts(&all).is_empty(), "{:?}", alerts(&all));
        assert_eq!(all.iter().filter(|o| o.role == "SL").count(), 2);
    }

    /// A live update about an order the user placed in the broker's own app.
    fn by_user(leg: &OrderRow, id: &str, side: &str, filled: i64) -> crate::broker::BrokerOrder {
        crate::broker::BrokerOrder { order_id: id.into(), status: "COMPLETE".into(), filled, exchange: leg.exchange.clone(),
            symbol: leg.symbol.clone(), product: leg.product.clone(), side: side.into(), ..Default::default() }
    }

    async fn message(engine: &Arc<Engine>, update: crate::broker::BrokerOrder) -> bool {
        let account = engine.db.accounts().unwrap().remove(0);
        match engine.on_broker_message(account.id, update).await.unwrap() {
            Some(work) => { work.await.unwrap(); true }
            None => false,
        }
    }

    #[tokio::test]
    async fn a_close_at_the_broker_cancels_from_the_live_update_alone() {
        let engine = protected(&["a"], 25.0).await;
        let leg = entry(&engine, "OPT1");
        assert!(app_tag(&leg.tag) && app_tag(&stop(&engine, "a", "OPT1").tag), "every app order carries the mark");
        // Our own entry and stop-loss updates are never taken for the user's.
        let sl = stop(&engine, "a", "OPT1");
        let own = crate::broker::BrokerOrder { tag: sl.tag.clone(), ..by_user(&leg, &sl.broker_order_id, "BUY", 260) };
        assert!(!message(&engine, crate::broker::BrokerOrder { status: "TRIGGER PENDING".into(), filled: 0, ..own.clone() }).await);
        assert!(!message(&engine, crate::broker::BrokerOrder { status: "OPEN".into(), ..by_user(&leg, &leg.broker_order_id, "BUY", 260) }).await);
        // Selling more, or another contract, closes nothing.
        message(&engine, by_user(&leg, "M0", "SELL", 260)).await;
        // What the user added comes off first when bought back.
        message(&engine, by_user(&leg, "M0b", "BUY", 260)).await;
        message(&engine, crate::broker::BrokerOrder { symbol: "OTHER".into(), ..by_user(&leg, "M1", "BUY", 260) }).await;
        assert_eq!(entry(&engine, "OPT1").outside, 0);

        message(&engine, by_user(&leg, "M2", "BUY", 65)).await;
        let target = || engine.db.orders().unwrap().into_iter().find(|o| o.role == "TGT" && o.symbol == "OPT1").unwrap();
        assert_eq!((stop(&engine, "a", "OPT1").quantity, target().quantity), (195, 195));
        message(&engine, by_user(&leg, "M2", "BUY", 65)).await; // the same update again
        assert_eq!(entry(&engine, "OPT1").outside, 65);
        message(&engine, by_user(&leg, "M2", "BUY", 260)).await; // the rest of that order fills
        engine.watch_once().await.unwrap();
        assert_eq!(entry(&engine, "OPT1").outside, 260);
        assert_eq!((stop(&engine, "a", "OPT1").status.as_str(), target().status.as_str()), ("CANCELLED", "CANCELLED"));
        assert_eq!(stop(&engine, "a", "OPT2").status, "TRIGGER PENDING");
        price(&engine, 1, 140.0, 141.0);
        assert_eq!(guard(&engine).await, 0, "nothing is bought for a leg the user closed");
    }

    #[tokio::test]
    async fn old_trades_and_extra_holdings_do_not_remove_a_stop_loss() {
        let engine = protected(&["a"], 0.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        let leg = entry(&engine, "OPT1");
        // A buy already in the book when the basket went: a late update about it changes nothing.
        engine.db.new_outside_fill(account.id, "EARLIER", 260).unwrap();
        message(&engine, by_user(&leg, "EARLIER", "BUY", 260)).await;
        assert_eq!(entry(&engine, "OPT1").outside, 0);
        // The user also sells 65 of the same contract: buying 65 back comes out of that first.
        engine.brokers.fake_manual(account.id, &leg, "SELL", 65);
        compare(&engine).await;
        compare(&engine).await;
        message(&engine, by_user(&leg, "M9", "BUY", 65)).await;
        assert_eq!((entry(&engine, "OPT1").outside, stop(&engine, "a", "OPT1").quantity), (0, 260));
    }

    #[tokio::test]
    async fn closed_by_user_and_stop_loss_both_is_shouted_about() {
        let engine = protected(&["a"], 0.0).await;
        let leg = entry(&engine, "OPT1");
        let sl = stop(&engine, "a", "OPT1");
        engine.apply_update(sl.account_id, &filled(&sl, 260, "COMPLETE")).await.unwrap();
        // The user's order filled at the same time, and its update arrives after.
        let account = engine.db.accounts().unwrap().remove(0);
        engine.db.add_outside(leg.id, 260).unwrap();
        let all = engine.db.orders().unwrap();
        assert!(alerts(&all).iter().any(|a| a.urgent && a.message.starts_with("Closed TWICE") && a.account == account.name), "{:?}", alerts(&all));
    }

    #[test]
    fn a_pushed_cancel_beats_a_stale_order_book() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let update = |status: &str| crate::broker::BrokerOrder { order_id: "A1".into(), status: status.into(), ..Default::default() };
        let row = |status: &str| crate::broker::BookRow { time: String::new(), symbol: String::new(), exchange: String::new(), product: String::new(),
            side: String::new(), order_type: String::new(), quantity: 65, filled: 0, price: 10.0, avg_price: 0.0, status: status.into(),
            order_id: "A1".into(), trade_id: String::new(), message: String::new(), trigger: 0.0, tag: String::new() };
        engine.note_pushed(1, &update("CANCELLED"));
        engine.note_pushed(1, &update("OPEN")); // an older message arriving late
        let mut rows = vec![row("OPEN")];
        engine.overlay(1, &mut rows);
        assert_eq!(rows[0].status, "CANCELLED");
        assert_eq!(engine.pushed_for(1).len(), 1);
        assert!(engine.pushed_for(2).is_empty());
    }

    #[tokio::test]
    async fn with_the_stream_connected_the_order_book_is_left_alone() {
        let engine = protected(&["a"], 0.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        assert_eq!(engine.accounts_with_open_orders().unwrap().len(), 1, "no stream: the book is asked");
        engine.order_streams.lock().unwrap().insert(account.id);
        assert!(engine.accounts_with_open_orders().unwrap().is_empty(), "every order has had news");
        // A stop-loss the user changes in the broker app is copied from the message itself.
        let sl = stop(&engine, "a", "OPT1");
        let change = crate::broker::BrokerOrder { price: 150.0, trigger: 145.0, quantity: sl.quantity, ..filled(&sl, 0, "TRIGGER PENDING") };
        message(&engine, change).await;
        let sl = stop(&engine, "a", "OPT1");
        assert_eq!((sl.price, sl.trigger_price), (150.0, 145.0));
        // An order that never got a message is looked up after a few seconds, and only then.
        engine.db.insert_orders([&mut OrderRow { id: 0, tag: new_tag('t'), status: "PLACED".into(), ..sl }].into_iter()).await.unwrap();
        assert!(engine.accounts_with_open_orders().unwrap().is_empty());
        tokio::time::sleep(Duration::from_millis(3100)).await;
        assert_eq!(engine.accounts_with_open_orders().unwrap().len(), 1);
        assert!(engine.accounts_with_open_orders().unwrap().is_empty(), "not again straight away");
    }

    #[tokio::test]
    async fn margin_is_checked_from_memory_at_send_and_used_up_by_each_send() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(1, "fake", "", "")).unwrap();
        engine.db.set_session(id, "fake-session").unwrap();
        let preview = || engine.preview(ticket(vec![id]), crude(), true);
        let (first, lines) = preview().await.unwrap();
        let (second, _) = preview().await.unwrap();
        // Room for one of the two only.
        engine.note_funds((id, true), lines[0].required * 1.5, Instant::now());
        assert!(engine.send(&first).await.unwrap().iter().all(|o| o.status == "PLACED"));
        let refused = engine.send(&second).await.unwrap();
        assert!(refused.iter().all(|o| o.status == "REJECTED" && o.message.starts_with("not sent: not enough margin")), "{refused:?}");
        // A newer read from the broker replaces the figure.
        engine.note_funds((id, true), 1_000_000.0, Instant::now() + Duration::from_secs(10));
        assert_eq!(engine.margin_free(id), Some(1_000_000.0));
    }

    #[tokio::test]
    async fn preview_shows_what_stop_losses_would_cost() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(3, "fake", "", "")).unwrap(); // multiplier 1
        engine.db.set_session(id, "fake-session").unwrap();
        let legs: Vec<Instrument> = (1..=2).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().zip(["SELL", "BUY"]).map(|(i, side)| LegSpec { instrument_id: i.id.clone(), lots: 1, side: side.into(), price: 100.0, market: false, max_slip: 0.0,
            sl_mode: SlMode::Points, sl_value: 20.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 0.0 }).collect();
        let (_, lines) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: vec![id] }, legs, true).await.unwrap();
        // Sold leg: trigger 120, limit 125. Bought leg: trigger 80, limit 75. 25 points on 65 each.
        assert_eq!(lines[0].stop_loss, 2.0 * 25.0 * 65.0, "{lines:?}");
        assert!(lines[0].stop_margin >= lines[0].required);
    }

    #[tokio::test]
    async fn some_margin_is_kept_spare() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        assert_eq!(engine.db.margin_use(), 95);
        let pool = (1, false);
        engine.note_funds(pool, 1000.0, Instant::now());
        assert!(engine.take_margin(pool, 960.0).unwrap_err().to_string().contains("may use 950"));
        engine.db.set_margin_use(100).unwrap();
        assert!(engine.take_margin(pool, 960.0).is_ok());
        assert!(engine.db.set_margin_use(120).is_err() && engine.db.set_margin_use(10).is_err());
    }

    #[tokio::test]
    async fn sold_legs_wait_for_the_hedge_and_are_not_sent_without_it() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in 1..=10 { ids.push(engine.db.add_account(&account(n, "fake", "", "")).unwrap()); }
        let id = ids[9]; // the tenth account's orders never fill
        engine.db.set_session(id, "fake-session").unwrap();
        let legs: Vec<Instrument> = (1..=2).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().zip(["SELL", "BUY"]).map(|(i, side)| LegSpec { instrument_id: i.id.clone(), lots: 1, side: side.into(), price: 100.0, market: false, max_slip: 0.0,
            sl_mode: SlMode::Percent, sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 0.0 }).collect();
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: vec![id] }, legs, true).await.unwrap();
        let sent = engine.send_basket(&plan).await.unwrap();
        let sell = sent.iter().find(|o| o.side == "SELL").unwrap();
        assert!(sell.status == "REJECTED" && sell.broker_order_id.is_empty() && sell.message.contains("hedge did not fill"), "{sent:?}");
        engine.refresh().await.unwrap();
        let all = engine.db.orders().unwrap();
        assert_eq!(all.iter().find(|o| o.side == "BUY").unwrap().status, "CANCELLED", "no hedge left waiting");
        assert!(alerts(&all).iter().any(|a| a.message.starts_with("Basket not placed")), "{:?}", alerts(&all));
    }

    #[test]
    fn a_refusal_for_asking_too_fast_is_recognised() {
        assert!(rate_limited("unreadable reply (HTTP 403 Forbidden)") && rate_limited("Access denied because of exceeding access rate"));
        assert!(!rate_limited("Insufficient funds") && !rate_limited("Invalid Token"));
    }

    #[tokio::test]
    async fn refused_stop_loss_closes_at_market_once_the_price_is_reached() {
        let engine = protected(&["a"], 25.0).await;
        let sl = stop(&engine, "a", "OPT1");
        engine.apply_update(sl.account_id, &filled(&sl, 0, "REJECTED")).await.unwrap();
        price(&engine, 1, 120.0, 121.0); // refused, but the price has not got there
        assert_eq!(guard(&engine).await, 0);
        price(&engine, 1, 131.0, 132.0);
        assert_eq!(guard(&engine).await, 1);
        engine.watch_once().await.unwrap();
        engine.watch_once().await.unwrap();
        let all = engine.db.orders().unwrap();
        let backup = all.iter().find(|o| o.role == "SL" && o.symbol == "OPT1" && o.order_type == "MARKET").expect("a market order");
        assert_eq!((backup.side.as_str(), backup.quantity, backup.status.as_str()), ("BUY", 260, "COMPLETE"));
        assert_eq!(all.iter().filter(|o| o.role == "SL" && o.symbol == "OPT1").count(), 2, "one refused, one market, no more");
        assert!(all.iter().filter(|o| o.role == "TGT" && o.symbol == "OPT1").all(|o| !alive_status(&o.status)));
        assert!(alerts(&all).is_empty() && engine.guard_alerts(&all).iter().all(|a| !a.message.contains("FAILED")), "{:?}", alerts(&all));
        assert_eq!(guard(&engine).await, 0, "never twice");
    }

    #[tokio::test]
    async fn refused_stop_loss_on_a_position_already_gone_sends_nothing() {
        let engine = protected(&["a"], 0.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        let sl = stop(&engine, "a", "OPT1");
        engine.apply_update(sl.account_id, &filled(&sl, 0, "REJECTED")).await.unwrap();
        engine.brokers.fake_manual(account.id, &entry(&engine, "OPT1"), "BUY", 260); // closed in the broker's app, not yet noticed
        price(&engine, 1, 140.0, 141.0);
        guard(&engine).await;
        let all = engine.db.orders().unwrap();
        assert!(all.iter().all(|o| !(o.role == "SL" && o.order_type == "MARKET")));
        assert!(engine.guard_alerts(&all).iter().any(|a| a.message.contains("no open position")));
    }

    #[test]
    fn brokers_refusal_tells_that_the_price_has_passed() {
        let said = "Trigger price for stoploss buy orders should be higher than the last traded price (LTP)";
        assert!(crate::guard::reached(true, 130.0, None, said));
        assert!(!crate::guard::reached(true, 130.0, None, "Insufficient Funds"));
        assert!(!crate::guard::reached(true, 130.0, Some(120.0), said), "a live price decides when there is one");
        assert!(crate::guard::reached(false, 8.0, Some(7.9), ""));
    }

    #[tokio::test]
    async fn a_part_filled_target_does_not_earn_a_second_stop_loss() {
        let engine = protected(&["a"], 25.0).await;
        let account = engine.db.accounts().unwrap().remove(0);
        let target = engine.db.orders().unwrap().into_iter().find(|o| o.role == "TGT" && o.symbol == "OPT1").unwrap();
        engine.apply_update(account.id, &filled(&target, 65, "OPEN")).await.unwrap();
        engine.settle(None).await.unwrap();
        // The broker now reports the smaller quantity the app itself asked for.
        let sl = stop(&engine, "a", "OPT1");
        message(&engine, crate::broker::BrokerOrder { quantity: sl.quantity - 65, price: sl.price, trigger: sl.trigger_price, ..filled(&sl, 0, "TRIGGER PENDING") }).await;
        engine.watch_once().await.unwrap();
        engine.watch_once().await.unwrap();
        let all = engine.db.orders().unwrap();
        assert_eq!(all.iter().filter(|o| o.symbol == "OPT1" && o.role == "SL").count(), 1, "no extra stop-loss");
        assert_eq!(all.iter().filter(|o| o.symbol == "OPT1" && o.role == "TGT").count(), 1, "no extra target");
        assert_eq!(stop(&engine, "a", "OPT1").quantity, sl.quantity, "the pair still covers the same");
    }

    #[tokio::test]
    async fn a_fill_reported_after_the_order_closed_still_counts() {
        let engine = protected(&["a"], 0.0).await;
        let sl = stop(&engine, "a", "OPT1");
        engine.apply_update(sl.account_id, &filled(&sl, 0, "CANCELLED")).await.unwrap();
        engine.apply_update(sl.account_id, &filled(&sl, 65, "OPEN")).await.unwrap();
        let now = stop(&engine, "a", "OPT1");
        assert_eq!((now.status.as_str(), now.filled), ("CANCELLED", 65), "the fill counts, the order stays closed");
    }

    #[tokio::test]
    async fn a_market_order_new_to_the_guard_is_pushed_after_a_moment() {
        let engine = protected(&["a"], 0.0).await;
        let sl = stop(&engine, "a", "OPT1");
        engine.db.changed_to_market(sl.id).unwrap();
        assert_eq!(guard(&engine).await, 0, "given a moment to fill");
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(guard(&engine).await, 1, "then pushed, and the count has not wrapped");
    }

    /// cargo test --release load_1000 -- --ignored --nocapture
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn load_1000_accounts_8_legs() {
        const ACCOUNTS: i64 = 1000;
        let dir = std::env::temp_dir().join(format!("te-load-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = Engine::new(Db::open(dir.join("load.db").to_str().unwrap(), &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let start = Instant::now();
        let mut ids = Vec::new();
        for n in 1..=ACCOUNTS {
            let id = engine.db.add_account(&account(n * 10 + 1, "fake", "", "")).unwrap(); // every account fills fully
            engine.db.set_session(id, "fake-session").unwrap();
            engine.order_streams.lock().unwrap().insert(id); // as with a live order websocket
            ids.push(id);
        }
        println!("LOAD add {ACCOUNTS} accounts: {:?}", start.elapsed());
        let time = |name: &str, work: &dyn Fn()| { let t = Instant::now(); work(); println!("LOAD {name}: {:?}", t.elapsed()); };
        time("read and decrypt all accounts once", &|| { engine.db.accounts().unwrap(); });

        let legs: Vec<Instrument> = (1..=8).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs: Vec<LegSpec> = legs.iter().enumerate().map(|(n, i)| LegSpec { instrument_id: i.id.clone(), lots: 1, side: if n < 4 { "BUY" } else { "SELL" }.into(),
            price: 100.0, market: false, max_slip: 0.0, sl_mode: SlMode::Percent, sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 25.0 }).collect();
        let t = Instant::now();
        let (plan, lines) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: ids }, legs, true).await.unwrap();
        println!("LOAD preview: {:?}, {} accounts ready", t.elapsed(), lines.iter().filter(|l| l.skip_reason.is_empty()).count());

        // What the order websockets would push.
        let socket = engine.clone();
        let pushing = tokio::spawn(async move {
            let mut seen = 0;
            loop {
                let new = socket.brokers.fake_since(seen);
                seen += new.len();
                // Each account has its own websocket, so messages arrive side by side, not one after another.
                for (account, mut update) in new { update.quantity = 1_000_000_000; let socket = socket.clone(); tokio::spawn(async move { socket.on_broker_message(account, update).await.unwrap(); }); }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let loops = [tokio::spawn(engine.clone().watch()), tokio::spawn(engine.clone().guard_stops()),
            // LOAD_NO_SYNC=1 leaves out the position comparison, to see how much of the time is its doing.
            { let engine = engine.clone(); tokio::spawn(async move { if std::env::var("LOAD_NO_SYNC").is_err() { engine.sync_brokers().await } }) },
            tokio::spawn(engine.clone().keep_funds_current())];
        *engine.screen_seen.lock().unwrap() = Some(Instant::now());

        let start = Instant::now();
        let sender = engine.clone();
        let sending = tokio::spawn(async move { sender.send_basket(&plan).await.unwrap() });
        let (mut first, mut entries_done, mut stops_done) = (None, None, None);
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let all = engine.db.orders().unwrap();
            let count = |test: &dyn Fn(&OrderRow) -> bool| all.iter().filter(|o| test(o)).count();
            let accepted = count(&|o| o.role == "ENTRY" && o.status != "SENDING");
            let answered = |role: &str, side: &str| count(&|o| o.role == role && (side.is_empty() || o.side == side) && o.status != "SENDING");
            println!("LOAD t={:>5.1}s buys {:>4} | sells {:>4} | stop-loss recorded {:>4} answered {:>4} | target answered {:>4}", start.elapsed().as_secs_f64(),
                answered("ENTRY", "BUY"), answered("ENTRY", "SELL"), count(&|o| o.role == "SL"), answered("SL", ""), answered("TGT", ""));
            let stops = count(&|o| o.role == "SL" && o.status != "SENDING");
            if first.is_none() && accepted > 0 { first = Some(start.elapsed()); }
            if entries_done.is_none() && accepted == 8000 { entries_done = Some(start.elapsed()); }
            // The fake broker leaves one account in ten unfilled and one in ten half filled, on purpose: done means
            // the sending has finished and every entry that filled has its stop-loss.
            let filled = count(&|o| o.role == "ENTRY" && o.filled > 0);
            if sending.is_finished() && filled > 0 && stops >= filled { stops_done = Some(start.elapsed()); break; }
            if start.elapsed() > Duration::from_secs(90) { break; }
        }
        let all = engine.db.orders().unwrap();
        let refused = all.iter().filter(|o| o.status == "REJECTED").count();
        let filled = all.iter().filter(|o| o.role == "ENTRY" && o.filled > 0).count();
        println!("LOAD first order accepted {first:?} | all entries {entries_done:?} | all stop-losses {stops_done:?}");
        println!("LOAD entries filled {filled}/8000, stop-losses placed {}/8000, refused {refused}", all.iter().filter(|o| o.role == "SL" && o.status != "SENDING").count());
        let hedge = all.iter().filter(|o| o.message.contains("hedge")).count();
        println!("LOAD sells not sent because of the hedge wait: {hedge}");
        let mut states: BTreeMap<(String, String, bool), usize> = BTreeMap::new();
        for o in all.iter().filter(|o| o.role == "ENTRY") { *states.entry((o.side.clone(), o.status.clone(), o.filled > 0)).or_default() += 1; }
        println!("LOAD entry states (side, status, filled): {states:?}");
        sending.abort();
        for l in loops { l.abort(); }
        pushing.abort();
        // The cost of one pass of each repeated job, with everything in place.
        time(&format!("read all {} orders once", all.len()), &|| { engine.db.orders().unwrap(); });
        time("alerts for the screen", &|| { crate::basket::alerts(&all); });
        time("stop-loss guard alerts", &|| { engine.guard_alerts(&all); });
        let t = Instant::now(); engine.stops_needed(None).await.unwrap(); println!("LOAD look for missing stop-losses: {:?}", t.elapsed());
        let t = Instant::now(); engine.settle(None).await.unwrap(); println!("LOAD target / stop-loss check: {:?}", t.elapsed());
        let exits = engine.db.exit_orders().unwrap();
        let t = Instant::now(); let due = engine.guard_pass(&exits).unwrap(); println!("LOAD one stop-loss guard pass over {} rows: {:?}, {} due", exits.len(), t.elapsed(), due.len());
        drop(engine);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn filled(o: &OrderRow, quantity: i64, status: &str) -> crate::broker::BrokerOrder {
        crate::broker::BrokerOrder { order_id: o.broker_order_id.clone(), tag: o.tag.clone(), status: status.into(),
            filled: quantity, avg_price: o.price, ..Default::default() }
    }

    #[tokio::test]
    async fn target_and_stop_loss_cancel_each_other() {
        let engine = Engine::new(Db::open(":memory:", &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let id = engine.db.add_account(&account(1, "fake", "", "")).unwrap();
        engine.db.set_session(id, "fake-session").unwrap();
        let legs: Vec<Instrument> = (1..=2).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 2, side: "SELL".into(), price: 100.0, market: false, max_slip: 0.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 25.0 }).collect();
        let (plan, _) = engine.preview_basket(BasketTicket { product: "MIS".into(), legs: specs, account_ids: vec![id] }, legs, true).await.unwrap();
        engine.send_basket(&plan).await.unwrap();
        engine.watch_once().await.unwrap();
        engine.watch_once().await.unwrap(); // no second pair
        let all = engine.db.orders().unwrap();
        let of = |role: &str, symbol: &str| all.iter().find(|o| o.role == role && o.symbol == symbol).unwrap().clone();
        assert_eq!(all.iter().filter(|o| o.role == "SL" || o.role == "TGT").count(), 4);
        let target = of("TGT", "OPT1");
        assert_eq!((target.side.as_str(), target.order_type.as_str(), target.price, target.status.as_str()), ("BUY", "LIMIT", 75.0, "OPEN"));
        assert!(engine.settle(None).await.unwrap().is_empty(), "nothing filled, nothing to do");

        // "Cancel all" keeps both halves.
        engine.bulk(None, None, false).await.unwrap();
        assert!(engine.db.orders().unwrap().iter().filter(|o| o.role == "SL" || o.role == "TGT").all(|o| alive_status(&o.status)));

        // Leg 1: a part fill of the target shrinks the stop-loss, the rest cancels it.
        engine.apply_update(id, &filled(&target, 65, "OPEN")).await.unwrap();
        let tried = engine.settle(None).await.unwrap();
        assert!(matches!(&tried[..], [Settle::Resize(o)] if o.role == "SL" && o.quantity == target.quantity - 65), "{tried:?}");
        engine.apply_update(id, &filled(&target, target.quantity, "COMPLETE")).await.unwrap();
        let tried = engine.settle(None).await.unwrap();
        assert!(matches!(&tried[..], [Settle::Cancel(o)] if o.tag == of("SL", "OPT1").tag), "{tried:?}");
        // Leg 2: the stop-loss fills, so its target is cancelled.
        let stop = of("SL", "OPT2");
        engine.apply_update(id, &filled(&stop, stop.quantity, "COMPLETE")).await.unwrap();
        let tried = engine.settle(None).await.unwrap();
        assert!(matches!(&tried[..], [Settle::Cancel(o)] if o.tag == of("TGT", "OPT2").tag), "{tried:?}");

        engine.watch_once().await.unwrap();
        let all = engine.db.orders().unwrap();
        assert!(all.iter().filter(|o| o.role == "SL" || o.role == "TGT").all(|o| !alive_status(&o.status)), "{all:?}");
        assert_eq!(all.iter().filter(|o| o.role == "SL" || o.role == "TGT").count(), 4, "closed legs get no new orders");
        assert!(alerts(&all).is_empty(), "{:?}", alerts(&all));
    }

    fn alive_status(status: &str) -> bool { !FINAL.contains(&status) }

    /// cargo test --release bench -- --ignored --nocapture
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn bench_200_accounts_18_legs() {
        // A folder of its own: the accounts file sits beside the database.
        let dir = std::env::temp_dir().join(format!("te-bench-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("bench.db");
        let engine = Engine::new(Db::open(path.to_str().unwrap(), &[7u8; 32]).unwrap(), Brokers::new(false, String::new(), String::new()));
        let mut ids = Vec::new();
        for n in 1..=200 {
            let id = engine.db.add_account(&account(n * 10 + 1, "fake", "", "")).unwrap(); // every account fills fully
            engine.db.set_session(id, "fake-session").unwrap();
            ids.push(id);
        }
        let legs: Vec<Instrument> = (1..=18).map(|n| option(&format!("NFO:{n}"), &format!("OPT{n}"))).collect();
        let specs = legs.iter().map(|i| LegSpec { instrument_id: i.id.clone(), lots: 1, side: "SELL".into(), price: 100.0, market: false, max_slip: 0.0, sl_mode: SlMode::Percent,
            sl_value: 30.0, sl_gap: 5.0, target_mode: SlMode::Percent, target_value: 0.0 }).collect();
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
        let _ = std::fs::remove_dir_all(dir);
    }
}
