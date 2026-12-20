//! Watches every resting basket stop-loss. The moment the price has gone past its limit while it is still
//! unfilled, that same order is changed to a market order; no second order is created.
//!
//! A stop-loss the broker REFUSED has no order to change. Then the price is watched in its place, and once it
//! has reached the trigger (at once, if it already had) the position is closed with a market order, after the
//! broker's positions confirm it is still open.
use crate::{basket::{Alert, SlRule, RETRIED}, db::{Account, OrderRow, FINAL}, engine::{new_tag, now_stamp, Engine}, feed::Depth};
use anyhow::Result;
use std::{collections::{HashMap, HashSet}, sync::{atomic::Ordering, Arc}, time::{Duration, Instant}};

/// A change that has not filled the order is sent again after this long, up to `ATTEMPTS` times in all.
const AGAIN: Duration = Duration::from_millis(500);
const ATTEMPTS: u32 = 6;
/// Without a price that says so: a stop-loss the broker shows as triggered and still unfilled for this long is changed too.
const TRIGGERED_GRACE: Duration = Duration::from_secs(1);
/// Time for a new stop-loss to get its first price before it is called unwatched.
const WARM_UP: Duration = Duration::from_secs(3);
/// A contract with no update for this long is not counted as watched.
const SILENT: Duration = Duration::from_secs(60);
/// A price older than this does not start a change by itself.
const PRICE_FRESH: Duration = Duration::from_secs(10);

/// How often orders that are waiting on time (a retry, a second's grace) are looked at again.
const SOON: Duration = Duration::from_millis(100);
/// How often every stop-loss is gone through, whatever has or has not happened.
const ALL_AGAIN: Duration = Duration::from_secs(1);

/// The guard's own copy of the orders that concern stop-losses, kept by account and brought up to date one
/// changed order at a time, so that an event costs as much as the accounts it touches and no more.
#[derive(Default)]
struct View {
    accounts: HashMap<i64, HashMap<i64, OrderRow>>,
    /// Which accounts have a stop-loss on each contract.
    contracts: HashMap<String, HashSet<i64>>,
    /// Accounts with an order that time alone can change: triggered, turned to market, or refused.
    waiting: HashSet<i64>,
}

impl View {
    /// Takes in new or changed orders and returns the accounts they belong to.
    fn apply(&mut self, rows: Vec<OrderRow>) -> HashSet<i64> {
        let mut touched = HashSet::new();
        for row in rows {
            if row.role != "SL" && row.role != "TGT" && row.outside == 0 { continue; }
            touched.insert(row.account_id);
            let account = self.accounts.entry(row.account_id).or_default();
            // The contract never changes, so it is worked out once, when the order is first seen.
            if row.role == "SL" && !account.contains_key(&row.id) {
                if let Some((exchange, token)) = key(&row) { self.contracts.entry(format!("{exchange}|{token}")).or_default().insert(row.account_id); }
            }
            account.insert(row.id, row);
        }
        for id in &touched {
            let waiting = self.accounts.get(id).is_some_and(|orders| orders.values()
                .any(|o| o.role == "SL" && (refused(o) || (!FINAL.contains(&o.status.as_str()) && (o.status == "OPEN" || o.order_type == "MARKET")))));
            if waiting { self.waiting.insert(*id); } else { self.waiting.remove(id); }
        }
        touched
    }

    fn rows(&self, accounts: &HashSet<i64>) -> Vec<OrderRow> {
        accounts.iter().filter_map(|a| self.accounts.get(a)).flat_map(|orders| orders.values().cloned()).collect()
    }

    fn all(&self) -> Vec<OrderRow> { self.accounts.values().flat_map(|orders| orders.values().cloned()).collect() }
}

/// What the guard remembers about one stop-loss order.
pub struct Watch {
    seen: Instant,
    triggered: Option<Instant>,
    sent: u32,
    last: Option<Instant>,
    busy: bool,
    error: String,
}

impl Default for Watch {
    fn default() -> Self { Watch { seen: Instant::now(), triggered: None, sent: 0, last: None, busy: false, error: String::new() } }
}

/// True once the price is past the limit, so the resting order can no longer fill there.
/// `buy` = the stop-loss buys back a sell. The last trade must also have reached the trigger,
/// so that a wide spread on a quiet contract does not count.
pub fn skipped(buy: bool, trigger: f64, limit: f64, ltp: f64, depth: &Depth) -> bool {
    if buy {
        ltp >= trigger && depth.asks.first().is_some_and(|a| a.0 > limit)
    } else {
        ltp <= trigger && depth.bids.first().is_some_and(|b| b.0 < limit)
    }
}

/// The market data key "exchange type|token" of an order's contract, if the feed carries it.
fn key(o: &OrderRow) -> Option<(u8, String)> {
    let rule: SlRule = serde_json::from_str(&o.sl_rule).ok()?;
    let (exchange, token) = rule.feed.split_once('|')?;
    Some((exchange.parse().ok()?, token.to_string()))
}

/// A refused stop-loss the guard still has to act for.
fn refused(o: &OrderRow) -> bool { o.role == "SL" && o.order_type == "SL" && o.status == "REJECTED" && !o.message.starts_with(RETRIED) }

/// True if the price is at or past where the stop-loss should have acted. `ltp` is None without a live price;
/// then the broker's own words are used: it refuses a stop whose trigger the price has already passed.
pub fn reached(buy: bool, trigger: f64, ltp: Option<f64>, refusal: &str) -> bool {
    match ltp {
        Some(last) => if buy { last >= trigger } else { last <= trigger },
        None => { let m = refusal.to_lowercase(); m.contains("trigger") && (m.contains("ltp") || m.contains("last traded")) }
    }
}

/// What a stop-loss's quantity depends on, found once for all of them.
struct Related<'a> {
    /// The target of each pair, by (account, the part of the tag the pair shares).
    target: HashMap<(i64, &'a str), &'a OrderRow>,
    /// Entries something was closed on outside the app, by tag.
    entry: HashMap<&'a str, &'a OrderRow>,
    /// Exit fills by the entry's tag.
    exited: HashMap<&'a str, i64>,
}

fn related<'a>(exits: &'a [OrderRow]) -> Related<'a> {
    let mut r = Related { target: HashMap::new(), entry: HashMap::new(), exited: HashMap::new() };
    for o in exits {
        match o.role.as_str() {
            "TGT" => { r.target.insert((o.account_id, o.tag.get(1..).unwrap_or_default()), o); }
            "ENTRY" => { r.entry.insert(o.tag.as_str(), o); }
            _ => {}
        }
        if !o.parent_tag.is_empty() { *r.exited.entry(o.parent_tag.as_str()).or_default() += o.filled; }
    }
    r
}

/// Unfilled quantity of a stop-loss, less what its target has already bought back.
fn remaining(sl: &OrderRow, r: &Related) -> (i64, i64) {
    let target = r.target.get(&(sl.account_id, sl.tag.get(1..).unwrap_or_default()));
    let mut total = sl.quantity - target.map_or(0, |t| t.filled);
    // What the user closed at the broker must not be bought again, even before the cancel is confirmed.
    if let Some(e) = r.entry.get(sl.parent_tag.as_str()).filter(|e| e.account_id == sl.account_id) {
        let exited = r.exited.get(e.tag.as_str()).copied().unwrap_or(0);
        total = total.min(sl.filled + (e.filled - e.outside - exited).max(0));
    }
    (total, total - sl.filled)
}

fn live_stops<'a, 'r>(exits: &'a [OrderRow], r: &'r Related<'a>) -> impl Iterator<Item = &'a OrderRow> + use<'a, 'r> {
    exits.iter().filter(move |o| o.role == "SL" && !FINAL.contains(&o.status.as_str()) && !o.broker_order_id.is_empty() && remaining(o, r).1 > 0)
}

impl Engine {
    /// Decides which stop-losses to change now. Returns each as the market order to send.
    fn skips(&self, exits: &[OrderRow]) -> Vec<OrderRow> {
        let feed_up = self.prices_live.load(Ordering::Relaxed);
        let (depth, ltp) = (self.depth.lock().unwrap(), self.ltp.lock().unwrap());
        let mut watching = self.watching.lock().unwrap();
        let mut states = self.guard.lock().unwrap();
        let mut due = Vec::new();
        let index = related(exits);
        for o in live_stops(exits, &index) {
            let state = states.entry(o.id).or_default();
            let key = key(o);
            if let Some(key) = &key { watching.insert(key.clone(), Instant::now()); } // keeps its price coming
            state.triggered = if o.status == "OPEN" { state.triggered.or_else(|| Some(Instant::now())) } else { None };
            if state.busy || state.sent >= ATTEMPTS || state.last.is_some_and(|at| at.elapsed() < AGAIN) { continue; }
            let price_says = feed_up && key.is_some_and(|(e, token)| {
                let key = format!("{e}|{token}");
                match (depth.get(&key).filter(|d| d.at.elapsed() < PRICE_FRESH), ltp.get(&key)) {
                    (Some(d), Some(&last)) => skipped(o.side == "BUY", o.trigger_price, o.price, last, d),
                    _ => false,
                }
            });
            let broker_says = state.triggered.is_some_and(|at| at.elapsed() >= TRIGGERED_GRACE);
            // A market order just placed is given a second to fill before it is pushed again.
            if o.order_type == "MARKET" && state.last.is_none() && state.seen.elapsed() < Duration::from_secs(1) { continue; }
            // Once changed, it stays a market order and is pushed again until it fills.
            if o.order_type != "MARKET" && !price_says && !broker_says { continue; }
            state.busy = true;
            state.sent += 1;
            due.push(OrderRow { order_type: "MARKET".into(), quantity: remaining(o, &index).0, ..o.clone() });
        }
        due
    }

    /// One pass: starts every change that is due, each on its own so that no account waits for another.
    pub(crate) fn guard_pass(self: &Arc<Self>, exits: &[OrderRow]) -> Result<Vec<tokio::task::JoinHandle<()>>> {
        let mut tasks: Vec<_> = self.refused_due(exits).into_iter().map(|o| {
            let engine = self.clone();
            tokio::spawn(async move { engine.close_at_market(o).await })
        }).collect();
        let due = self.skips(exits);
        if due.is_empty() { return Ok(tasks); }
        let accounts: HashMap<i64, Account> = self.db.accounts_shared()?.iter().filter(|a| a.logged_in()).map(|a| (a.id, a.clone())).collect();
        tasks.extend(due.into_iter().map(|o| {
            let (engine, account) = (self.clone(), accounts.get(&o.account_id).cloned());
            tokio::spawn(async move { engine.to_market(account, o).await })
        }));
        Ok(tasks)
    }

    /// Refused stop-losses whose price has been reached.
    fn refused_due(&self, exits: &[OrderRow]) -> Vec<OrderRow> {
        let feed_up = self.prices_live.load(Ordering::Relaxed);
        let (depth, ltp) = (self.depth.lock().unwrap(), self.ltp.lock().unwrap());
        let mut watching = self.watching.lock().unwrap();
        let mut states = self.guard.lock().unwrap();
        exits.iter().filter(|o| refused(o)).filter_map(|o| {
            let key = key(o);
            if let Some(key) = &key { watching.insert(key.clone(), Instant::now()); }
            let price = key.filter(|_| feed_up).and_then(|(e, token)| {
                let key = format!("{e}|{token}");
                depth.get(&key).filter(|d| d.at.elapsed() < PRICE_FRESH).and_then(|_| ltp.get(&key).copied())
            });
            let state = states.entry(o.id).or_default();
            if state.busy || state.sent >= ATTEMPTS || state.last.is_some_and(|at| at.elapsed() < AGAIN) { return None; }
            if !reached(o.side == "BUY", o.trigger_price, price, &o.message) { return None; }
            state.busy = true;
            state.sent += 1;
            Some(o.clone())
        }).collect()
    }

    /// Buys (or sells) back what a refused stop-loss should have protected, at market.
    async fn close_at_market(self: Arc<Self>, sl: OrderRow) {
        let result = self.try_close(&sl).await;
        if let Err(e) = &result { tracing::error!("{} {}: could not close at market after the stop-loss was refused: {e}", sl.account, sl.symbol); }
        if let Some(state) = self.guard.lock().unwrap().get_mut(&sl.id) {
            state.busy = false;
            state.last = Some(Instant::now());
            state.error = result.err().map(|e| e.to_string()).unwrap_or_default();
        }
    }

    async fn try_close(self: &Arc<Self>, sl: &OrderRow) -> Result<()> {
        let a = self.db.accounts()?.into_iter().find(|a| a.id == sl.account_id && a.logged_in()).ok_or_else(|| anyhow::anyhow!("account is not logged in"))?;
        // What the leg still has unprotected. Nothing, if the user or another order has closed it.
        let unprotected = |all: &[OrderRow]| -> i64 {
            let Some(e) = all.iter().find(|e| e.role == "ENTRY" && e.account_id == sl.account_id && e.tag == sl.parent_tag) else { return 0 };
            let exits = || all.iter().filter(|x| x.parent_tag == e.tag);
            let exited: i64 = exits().map(|x| x.filled).sum();
            let resting: i64 = exits().filter(|x| x.role == "SL" && !FINAL.contains(&x.status.as_str())).map(|x| (x.quantity - x.filled).max(0)).sum();
            e.filled - e.outside - exited - resting
        };
        if unprotected(&self.db.orders_for(sl.account_id)) <= 0 { return Ok(()); }
        // One read, so that a position already gone is never opened again the other way.
        let net: i64 = self.brokers.positions(&a).await?.iter()
            .filter(|p| p.exchange == sl.exchange && p.symbol == sl.symbol && p.product == sl.product).map(|p| p.quantity).sum();
        let held = if sl.side == "BUY" { -net } else { net };
        if held <= 0 { anyhow::bail!("the broker shows no open position"); }
        // The leftover target must be gone first, or both could close it.
        for t in self.db.orders_for(sl.account_id).iter().filter(|t| t.role == "TGT" && t.account_id == sl.account_id && t.tag[1..] == sl.tag[1..]
            && !FINAL.contains(&t.status.as_str()) && !t.broker_order_id.is_empty()) {
            self.brokers.limits.acquire_urgent(&a.broker, a.id).await?;
            self.brokers.cancel(&a, t).await?;
        }
        let order = {
            let _one = self.protecting.lock().await; // no stop-loss is being worked out while this is recorded
            let all = self.db.orders_for(sl.account_id);
            let quantity = unprotected(&all).min(held);
            if quantity <= 0 || !all.iter().any(|o| o.id == sl.id && refused(o)) { return Ok(()); }
            let mut order = OrderRow { id: 0, tag: new_tag('s'), broker_order_id: String::new(), order_type: "MARKET".into(), price: 0.0, trigger_price: 0.0,
                quantity, status: "SENDING".into(), filled: 0, avg_price: 0.0, message: String::new(), created: now_stamp(), ..sl.clone() };
            self.db.set_message(sl.id, &format!("{RETRIED}Refused; closed at market instead. {}", sl.message))?;
            self.db.insert_orders(std::iter::once(&mut order)).await?;
            order
        };
        tracing::warn!("{} {}: stop-loss refused and price reached, closing {} at market", sl.account, sl.symbol, order.quantity);
        self.dispatch(vec![(a, order)]).await;
        Ok(())
    }

    async fn to_market(&self, account: Option<Account>, o: OrderRow) {
        let result = async {
            let a = account.as_ref().ok_or_else(|| anyhow::anyhow!("account is not logged in"))?;
            self.brokers.limits.acquire_urgent(&a.broker, a.id).await?;
            self.brokers.modify(a, &o).await?;
            self.db.changed_to_market(o.id)
        }.await;
        match &result {
            Ok(()) => tracing::warn!("{} {}: stop-loss skipped, changed to market", o.account, o.symbol),
            Err(e) => tracing::error!("{} {}: could not change the stop-loss to market: {e}", o.account, o.symbol),
        }
        if let Some(state) = self.guard.lock().unwrap().get_mut(&o.id) {
            state.busy = false;
            state.last = Some(Instant::now());
            state.error = result.err().map(|e| e.to_string()).unwrap_or_default();
        }
        self.changed.notify_one(); // read the order's new status without waiting
    }

    /// Stop-losses that were skipped or are not being watched.
    pub fn guard_alerts(&self, orders: &[OrderRow]) -> Vec<Alert> {
        let feed_up = self.prices_live.load(Ordering::Relaxed);
        let exits: Vec<OrderRow> = orders.iter().filter(|o| o.role == "SL" || o.role == "TGT" || o.outside > 0).cloned().collect();
        let (depth, states) = (self.depth.lock().unwrap(), self.guard.lock().unwrap());
        let not_closed = orders.iter().filter(|o| refused(o)).filter_map(|o| {
            let error = states.get(&o.id).map(|s| s.error.as_str()).filter(|e| !e.is_empty())?;
            Some(Alert { batch: o.batch.clone(), account: o.account.clone(), display: o.display.clone(), urgent: true,
                message: format!("Stop-loss REFUSED and the market close FAILED: {error}. Exit in the broker app.") })
        });
        let index = related(&exits);
        live_stops(&exits, &index).filter_map(|o| {
            let state = states.get(&o.id);
            let error = state.map(|s| s.error.as_str()).unwrap_or_default();
            let tried = state.map_or(0, |s| s.sent);
            let message = if !error.is_empty() {
                format!("STOP-LOSS SKIPPED and the change to market FAILED: {error}. Exit in the broker app.")
            } else if o.order_type == "MARKET" {
                let more = if tried >= ATTEMPTS { " Exit in the broker app." } else { "" };
                format!("Stop-loss closing at MARKET, NOT filled yet.{more}")
            } else if o.status == "OPEN" {
                "Stop-loss triggered and not filled; changing it to market.".into()
            } else {
                let priced = feed_up && key(o).is_some_and(|(e, t)| depth.get(&format!("{e}|{t}")).is_some_and(|d| d.at.elapsed() < SILENT));
                if priced || state.is_none_or(|s| s.seen.elapsed() < WARM_UP) { return None; }
                "Stop-loss is NOT being watched (no live price). It changes to market only after the broker reports it triggered.".into()
            };
            Some(Alert { batch: o.batch.clone(), account: o.account.clone(), display: o.display.clone(), message, urgent: true })
        }).chain(not_closed).collect()
    }

    /// Runs for the life of the server: woken by every price and every order change.
    pub async fn guard_stops(self: Arc<Self>) {
        let mut revs = self.db.revisions();
        let mut tick = tokio::time::interval(SOON);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let (mut view, mut seen, mut shown) = (View::default(), None, String::new());
        let (mut soon, mut everyone, mut day) = (Instant::now(), Instant::now(), String::new());
        loop {
            tokio::select! {
                _ = self.priced.notified() => {}
                _ = revs.changed() => {}
                _ = tick.tick() => {}
            }
            if day != crate::db::today() { (view, seen, day) = (View::default(), None, crate::db::today()); }
            // Only the orders that changed are taken in again.
            let now = revs.borrow_and_update().orders;
            let mut look = HashSet::new();
            if seen != Some(now) {
                let rows = match self.db.changed_since(seen) {
                    Some(ids) => self.db.orders_by_id(&ids.into_iter().collect::<Vec<_>>()),
                    None => self.db.exit_orders(),
                };
                match rows {
                    Ok(rows) => { look = view.apply(rows); seen = Some(now); }
                    Err(e) => { tracing::error!("stop-loss guard could not read orders: {e:#}"); continue; }
                }
            }
            // A price concerns only the accounts with a stop-loss on that contract.
            let ticked = std::mem::take(&mut *self.ticked.lock().unwrap());
            for contract in &ticked {
                if let Some(accounts) = view.contracts.get(contract) { look.extend(accounts); }
            }
            if soon.elapsed() >= SOON {
                soon = Instant::now();
                look.extend(&view.waiting);
            }
            let all = everyone.elapsed() >= ALL_AGAIN;
            if all { everyone = Instant::now(); look.extend(view.accounts.keys()); }
            if look.is_empty() { continue; }
            if let Err(e) = self.guard_pass(&view.rows(&look)) { tracing::error!("stop-loss guard failed: {e:#}"); }
            if !all { continue; }
            // The screen is told when a warning appears or goes, even if no order changed.
            let rows = view.all();
            let alerts: String = self.guard_alerts(&rows).iter().map(|a| format!("{}|{}|{};", a.account, a.display, a.message)).collect();
            if alerts != shown {
                shown = alerts;
                if let Some(o) = rows.first() { self.db.touch(o.id); }
            }
        }
    }
}
