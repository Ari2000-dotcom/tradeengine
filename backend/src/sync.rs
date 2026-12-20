//! Keeps the app in step with what the user does at the broker.
//!
//! A basket leg closed outside the app (broker app, website, auto square-off) must lose its stop-loss and target,
//! or they would open a new position when the price gets there. Two ways, fast and sure:
//!
//! 1. Direct: a live order update shows a new fill on the closing side of a leg, from an order that is not one of
//!    our basket orders. The stop-loss and target are cancelled at once.
//! 2. Backup, for a missed or dropped update: see below.
//!    Two things have to agree before anything is
//! removed: the broker's order book shows a fill on the closing side that no basket order of ours made, and the
//! broker's positions hold less than the app expects. Edits to our resting stop-losses and targets are copied too.
use crate::{basket::Alert, broker::{BookRow, BrokerOrder, Position}, db::{Account, OrderRow, FINAL}, engine::{app_tag, Engine}};
use anyhow::Result;
use std::{collections::{BTreeMap, HashMap, HashSet}, sync::Arc, time::{Duration, Instant}};

/// How often each account with open legs is compared, on top of every live order update.
const EVERY: Duration = Duration::from_secs(1);
/// Angel One allows one order book read a second, shared with the fill checks, so with nothing amiss it is read this seldom.
const BOOK_EVERY: Duration = Duration::from_secs(5);
/// A connected account's positions are still compared this often: a live stream can miss a message without dropping.
const LIVE_CHECK: Duration = Duration::from_secs(10);
/// Allowed difference between this computer's clock and the broker's.
const CLOCK_SLACK: i64 = 10;

/// The position a basket leg belongs to.
type Key = (String, String, String, String); // exchange, symbol, product, entry side

#[derive(Default)]
pub struct Synced {
    /// Accounts being compared right now.
    busy: HashSet<i64>,
    /// When each connected account's positions were last compared.
    compared: HashMap<i64, Instant>,
    /// When each account's order book was last read here.
    book_read: HashMap<i64, Instant>,
    /// Quantity held beyond the baskets, by (account, position): (last reading, the figure relied on).
    /// A close at the broker is taken from this before it touches a leg.
    extra: HashMap<(i64, String), (i64, i64)>,
    /// Positions that do not match, by (account, contract): (passes in a row, warning).
    mismatch: HashMap<(i64, String), (u32, Alert)>,
}

fn slot(account: i64, (exchange, symbol, prod, side): &Key) -> (i64, String) { (account, format!("{exchange}|{symbol}|{prod}|{side}")) }
fn key(o: &OrderRow) -> Key { (o.exchange.clone(), o.symbol.clone(), o.product.clone(), o.side.clone()) }
fn alive(o: &OrderRow) -> bool { !FINAL.contains(&o.status.as_str()) }
fn product(p: &str) -> &str { match p { "INTRADAY" => "MIS", "CARRYFORWARD" => "NRML", "DELIVERY" => "CNC", other => other } }

fn seconds(clock: &str) -> Option<i64> {
    let mut parts = clock.get(..8)?.split(':').map(|p| p.parse::<i64>().ok());
    Some(parts.next()?? * 3600 + parts.next()?? * 60 + parts.next()??)
}
/// Seconds into the IST day of a broker's time such as "2026-12-19 10:15:00" or "19-Dec-2026 10:15:00".
fn broker_time(t: &str) -> Option<i64> { t.split_whitespace().find(|w| w.len() >= 8 && w.matches(':').count() >= 2).and_then(seconds) }
/// Our order stamps carry the UTC clock.
fn our_time(created: &str) -> Option<i64> { created.get(11..).and_then(seconds).map(|s| (s + 19_800) % 86_400) }

/// The other half of a stop-loss / target pair.
fn sibling<'a>(o: &OrderRow, orders: &'a [OrderRow]) -> Option<&'a OrderRow> {
    orders.iter().find(|x| x.account_id == o.account_id && (x.role == "SL" || x.role == "TGT") && x.role != o.role && x.tag[1..] == o.tag[1..])
}

/// `quantity` here is what the pair covers in all; the broker's order for one half asks for that less what the
/// other half has filled. An update can echo an older, larger request of ours, never a smaller one, so only a
/// smaller figure is the user's own change.
fn edited_quantity(o: &OrderRow, at_broker: i64, orders: &[OrderRow]) -> Option<i64> {
    let filled = sibling(o, orders).map_or(0, |x| x.filled);
    (at_broker > 0 && at_broker < o.quantity - filled).then_some(at_broker + filled)
}

/// Exit fills of one entry, by its stop-losses and targets.
fn exited(entry: &OrderRow, orders: &[OrderRow]) -> i64 {
    orders.iter().filter(|o| o.parent_tag == entry.tag).map(|o| o.filled).sum()
}
/// What the leg should still be holding.
fn open(entry: &OrderRow, orders: &[OrderRow]) -> i64 { (entry.filled - entry.outside - exited(entry, orders)).max(0) }

/// The quantity the broker holds for a leg's position, on the entry's side.
fn held(k: &Key, positions: &[Position]) -> i64 {
    let (exchange, symbol, prod, side) = k;
    let net: i64 = positions.iter().filter(|p| &p.exchange == exchange && &p.symbol == symbol && &p.product == prod).map(|p| p.quantity).sum();
    if side == "SELL" { -net } else { net }.max(0)
}

/// True if any position holds less than its legs should.
fn short(orders: &[OrderRow], positions: &[Position]) -> bool {
    let mut expected: BTreeMap<Key, i64> = BTreeMap::new();
    for e in orders.iter().filter(|o| o.role == "ENTRY") { *expected.entry(key(e)).or_default() += open(e, orders); }
    expected.iter().any(|(k, &quantity)| quantity > held(k, positions))
}

/// Accounts that have a basket leg holding or still buying / selling something; and those of them where
/// something was closed outside the app, so that exits may still need trimming.
fn accounts_with_legs<'a>(orders: &mut dyn Iterator<Item = &'a OrderRow>) -> (HashSet<i64>, HashSet<i64>) {
    let orders: Vec<&OrderRow> = orders.collect();
    let mut exited: HashMap<&str, i64> = HashMap::new();
    for o in orders.iter().filter(|o| !o.parent_tag.is_empty()) { *exited.entry(o.parent_tag.as_str()).or_default() += o.filled; }
    let (mut legs, mut trimmed) = (HashSet::new(), HashSet::new());
    for e in orders.iter().filter(|e| e.role == "ENTRY") {
        if alive(e) || e.filled - e.outside - exited.get(e.tag.as_str()).copied().unwrap_or(0) > 0 { legs.insert(e.account_id); }
        if e.outside > 0 { trimmed.insert(e.account_id); }
    }
    (legs, trimmed)
}

impl Engine {
    /// Runs for the life of the server: woken by every live order update, and once a second.
    pub async fn sync_brokers(self: Arc<Self>) {
        let mut tick = tokio::time::interval(EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = self.resync.notified() => {}
                _ = tick.tick() => {}
            }
            let (legs, trimmed) = self.db.scan(|orders| accounts_with_legs(orders));
            if legs.is_empty() && trimmed.is_empty() { continue; }
            let accounts = match self.db.accounts() {
                Ok(found) => found,
                Err(e) => { tracing::error!("broker sync could not read accounts: {e:#}"); continue; }
            };
            let streamed = self.order_streams.lock().unwrap().clone();
            for a in accounts.into_iter().filter(|a| a.logged_in() && (legs.contains(&a.id) || trimmed.contains(&a.id))) {
                if !self.synced.lock().unwrap().busy.insert(a.id) { continue; }
                let engine = self.clone();
                // Connected: nothing is read, only a cancel that did not go through is tried again.
                let live = streamed.contains(&a.id) && {
                    let mut synced = self.synced.lock().unwrap();
                    let due = synced.compared.get(&a.id).is_none_or(|at| at.elapsed() >= LIVE_CHECK);
                    if due { synced.compared.insert(a.id, Instant::now()); }
                    !due
                };
                // Between comparisons there is only work where something was closed outside the app.
                if live && !trimmed.contains(&a.id) { self.synced.lock().unwrap().busy.remove(&a.id); continue; }
                let mine = if live { self.db.orders_for(a.id) } else { Vec::new() };
                tokio::spawn(async move {
                    let result = if live { engine.trim_exits(&a, &mine, None).await } else { engine.sync_account(&a).await };
                    if let Err(e) = result { tracing::warn!("{}: could not compare with the broker: {e}", a.name); }
                    engine.synced.lock().unwrap().busy.remove(&a.id);
                });
            }
        }
    }

    /// Once, when the live stream (re)connects: one read of the order book and positions, for what was missed.
    pub(crate) async fn catch_up(&self, a: &Account) -> Result<()> {
        let positions = self.brokers.positions(a).await?;
        let book = self.brokers.broker_orders(a).await?;
        for b in &book {
            self.apply_update(a.id, &BrokerOrder { order_id: b.order_id.clone(), tag: b.tag.clone(), status: b.status.clone(),
                filled: b.filled, avg_price: b.avg_price, message: b.message.clone(), ..Default::default() }).await?;
        }
        let orders = self.db.orders_for(a.id);
        self.note_extra(a.id, &orders, &positions);
        self.copy_edits(&orders, &book)?;
        self.note_closed_outside(a, &positions, &book).await?;
        self.note_trades(a, &book)?; // counted now, so a later message about them is not news
        self.store_positions(a.id, Ok(positions));
        self.trim_exits(a, &self.db.orders_for(a.id), None).await
    }

    fn note_trades(&self, a: &Account, book: &[BookRow]) -> Result<()> {
        for b in book {
            if b.filled > 0 && !self.db.is_basket_order(a.id, &b.order_id, "")? { self.db.new_outside_fill(a.id, &b.order_id, b.filled)?; }
        }
        Ok(())
    }

    /// Before a basket goes: what is already held in its contracts, from the positions last read. Nothing is asked.
    pub(crate) fn note_holding(&self, account_id: i64, new: &[OrderRow], existing: &[OrderRow]) {
        let holdings = self.holdings.lock().unwrap();
        let Some(h) = holdings.get(&account_id) else { return };
        let mut synced = self.synced.lock().unwrap();
        for k in new.iter().map(key) {
            let ours: i64 = existing.iter().filter(|e| e.role == "ENTRY" && e.account_id == account_id && key(e) == k).map(|e| open(e, existing)).sum();
            let extra = (held(&k, &h.positions) - ours).max(0);
            synced.extra.insert(slot(account_id, &k), (extra, extra));
        }
    }

    /// The user changed one of our resting stop-losses or targets, as a live message says.
    fn copy_pushed_edit(&self, account_id: i64, u: &BrokerOrder) -> Result<()> {
        if FINAL.contains(&u.status.as_str()) || u.quantity <= 0 { return Ok(()); }
        let exits = self.db.orders_for(account_id); // only this client's: a message must not cost more as others trade
        let Some(o) = exits.iter().find(|o| o.account_id == account_id && o.broker_order_id == u.order_id && (o.role == "SL" || o.role == "TGT") && alive(o)) else { return Ok(()) };
        if let Some(quantity) = edited_quantity(o, u.quantity, &exits) { self.db.set_quantity(o.id, quantity)?; }
        if o.order_type != "MARKET" {
            let price = if u.price > 0.0 { u.price } else { o.price };
            let trigger = if u.trigger > 0.0 { u.trigger } else { o.trigger_price };
            if price != o.price || trigger != o.trigger_price { self.db.set_prices(o.id, price, trigger)?; }
        }
        Ok(())
    }

    /// A live order update from the broker. Returns the cancelling work if the user closed part of a leg.
    pub(crate) async fn on_broker_message(self: &Arc<Self>, account_id: i64, u: BrokerOrder) -> Result<Option<tokio::task::JoinHandle<()>>> {
        self.apply_update(account_id, &u).await?;
        self.copy_pushed_edit(account_id, &u)?;
        if u.filled <= 0 || u.symbol.is_empty() || (u.side != "BUY" && u.side != "SELL") { return Ok(None); }
        if self.db.is_basket_order(account_id, &u.order_id, &u.tag)? { return Ok(None); }
        // Our mark but no record of it here: not something to act on by itself. The position comparison still will.
        if app_tag(&u.tag) && !self.db.knows_tag(account_id, &u.tag)? { return Ok(None); }
        let engine = self.clone();
        Ok(Some(tokio::spawn(async move {
            if let Err(e) = engine.closed_by_user(account_id, &u).await { tracing::error!("could not act on a trade made at the broker: {e:#}"); }
        })))
    }

    async fn closed_by_user(&self, account_id: i64, u: &BrokerOrder) -> Result<()> {
        let side = if u.side == "BUY" { "SELL" } else { "BUY" }; // the entry side this trade closes
        let k: Key = (u.exchange.clone(), u.symbol.clone(), u.product.clone(), side.into());
        let cut_entries = {
            let _one = self.protecting.lock().await;
            let orders: Vec<OrderRow> = self.db.orders_for(account_id);
            let mut entries: Vec<&OrderRow> = orders.iter().filter(|o| o.role == "ENTRY" && key(o) == k && open(o, &orders) > 0).collect();
            entries.sort_by_key(|e| e.id);
            // Counted whether or not a leg is there now, so a later message about the same fill changes nothing.
            let mut left = self.db.new_outside_fill(account_id, &u.order_id, u.filled)?;
            if entries.is_empty() {
                // The user added to a position a leg is in: that much can be closed again without touching the leg.
                let same: Key = (k.0.clone(), k.1.clone(), k.2.clone(), u.side.clone());
                if left > 0 && orders.iter().any(|o| o.role == "ENTRY" && key(o) == same && open(o, &orders) > 0) {
                    let mut synced = self.synced.lock().unwrap();
                    let extra = synced.extra.entry(slot(account_id, &same)).or_insert((0, 0));
                    *extra = (extra.0 + left, extra.1 + left);
                }
                return Ok(());
            }
            if let Some(extra) = self.synced.lock().unwrap().extra.get_mut(&slot(account_id, &k)) {
                let own = left.min(extra.1);
                (extra.0, extra.1, left) = (extra.0 - own, extra.1 - own, left - own);
            }
            let mut cut_entries = HashSet::new();
            for e in entries {
                let cut = left.min(open(e, &orders));
                if cut == 0 { continue; }
                self.db.add_outside(e.id, cut)?;
                left -= cut;
                cut_entries.insert(e.id);
                tracing::warn!("{} {}: {cut} closed at the broker, cancelling its stop-loss and target", e.account, e.symbol);
            }
            cut_entries
        };
        if cut_entries.is_empty() { return Ok(()); }
        let Some(a) = self.db.accounts()?.into_iter().find(|a| a.id == account_id && a.logged_in()) else { return Ok(()) };
        let orders: Vec<OrderRow> = self.db.orders_for(account_id);
        self.trim_exits(&a, &orders, Some(&cut_entries)).await
    }

    /// Notes the trades already in the broker's book, so that a late update about an old one is not taken for a close.
    pub(crate) async fn note_earlier_trades(&self, a: &Account) -> Result<()> {
        for b in self.brokers.broker_orders(a).await? {
            if b.filled > 0 && !self.db.is_basket_order(a.id, &b.order_id, "")? { self.db.new_outside_fill(a.id, &b.order_id, b.filled)?; }
        }
        Ok(())
    }

    /// One comparison of one account. Positions are read first, so the order book is never the older of the two.
    pub(crate) async fn sync_account(&self, a: &Account) -> Result<()> {
        let positions = self.brokers.positions(a).await?;
        let orders = self.db.orders_for(a.id);
        // With a stream connected the book is read only when a position looks short.
        let due = !self.order_streams.lock().unwrap().contains(&a.id)
            && self.synced.lock().unwrap().book_read.get(&a.id).is_none_or(|at| at.elapsed() >= BOOK_EVERY);
        self.note_extra(a.id, &orders, &positions);
        if !due && !short(&orders, &positions) { return self.trim_exits(a, &orders, None).await; }
        let book = self.brokers.broker_orders(a).await?;
        self.synced.lock().unwrap().book_read.insert(a.id, Instant::now());
        self.copy_edits(&orders, &book)?;
        self.note_closed_outside(a, &positions, &book).await?;
        self.trim_exits(a, &self.db.orders_for(a.id), None).await
    }

    /// Remembers what is held on top of the baskets. It takes two readings to raise the figure.
    fn note_extra(&self, account_id: i64, orders: &[OrderRow], positions: &[Position]) {
        let mut expected: BTreeMap<Key, i64> = BTreeMap::new();
        for e in orders.iter().filter(|o| o.role == "ENTRY") { *expected.entry(key(e)).or_default() += open(e, orders); }
        let mut synced = self.synced.lock().unwrap();
        for (k, quantity) in expected {
            let now = (held(&k, positions) - quantity).max(0);
            let entry = synced.extra.entry(slot(account_id, &k)).or_insert((now, now));
            *entry = (now, now.min(entry.0));
        }
    }

    /// The user changed one of our resting stop-losses or targets at the broker.
    fn copy_edits(&self, orders: &[OrderRow], book: &[BookRow]) -> Result<()> {
        for o in orders.iter().filter(|o| (o.role == "SL" || o.role == "TGT") && alive(o) && !o.broker_order_id.is_empty()) {
            let Some(b) = book.iter().find(|b| b.order_id == o.broker_order_id && !FINAL.contains(&b.status.as_str())) else { continue };
            if let Some(quantity) = edited_quantity(o, b.quantity, orders) { self.db.set_quantity(o.id, quantity)?; }
            // A market order has no price or trigger to copy.
            if o.order_type != "MARKET" {
                let price = if b.price > 0.0 { b.price } else { o.price };
                let trigger = if b.trigger > 0.0 { b.trigger } else { o.trigger_price };
                if price != o.price || trigger != o.trigger_price { self.db.set_prices(o.id, price, trigger)?; }
            }
        }
        Ok(())
    }

    /// Records on each entry how much of it was closed outside the app.
    async fn note_closed_outside(&self, a: &Account, positions: &[Position], book: &[BookRow]) -> Result<()> {
        // Read under the lock, so that a close already taken from a live update is not counted again.
        let _one = self.protecting.lock().await;
        let all: Vec<OrderRow> = self.db.orders_for(a.id);
        let orders = &all[..];
        let ours: HashSet<&str> = orders.iter().filter(|o| !o.role.is_empty() && !o.broker_order_id.is_empty()).map(|o| o.broker_order_id.as_str()).collect();
        let mut groups: BTreeMap<Key, Vec<&OrderRow>> = BTreeMap::new();
        for e in orders.iter().filter(|o| o.role == "ENTRY") { groups.entry(key(e)).or_default().push(e); }
        for (k, mut entries) in groups {
            entries.sort_by_key(|e| e.id); // oldest first
            let (exchange, symbol, prod, side) = &k;
            let expected: i64 = entries.iter().map(|e| open(e, orders)).sum();
            let short = expected - held(&k, positions);
            let slot = slot(a.id, &k);
            if short <= 0 { self.synced.lock().unwrap().mismatch.remove(&slot); continue; }

            let first = entries.iter().filter_map(|e| our_time(&e.created)).min().unwrap_or(0);
            let closing = if side == "SELL" { "BUY" } else { "SELL" };
            let closes: Vec<&BookRow> = book.iter()
                .filter(|b| b.side == closing && &b.symbol == symbol && &b.exchange == exchange && product(&b.product) == prod)
                .filter(|b| !ours.contains(b.order_id.as_str()) && broker_time(&b.time).is_none_or(|t| t >= first - CLOCK_SLACK))
                .collect();
            let outside: i64 = closes.iter().map(|b| b.filled).sum();
            let mut left = short.min(outside - entries.iter().map(|e| e.outside).sum::<i64>()).max(0);
            let explained = left;
            for e in &entries {
                let cut = left.min(open(e, orders));
                if cut == 0 { continue; }
                self.db.add_outside(e.id, cut)?;
                left -= cut;
                tracing::warn!("{} {}: {cut} closed at the broker, removing its stop-loss and target", a.name, symbol);
            }
            if explained > 0 { for b in &closes { self.db.new_outside_fill(a.id, &b.order_id, b.filled)?; } }
            let unexplained = short - explained;
            let mut synced = self.synced.lock().unwrap();
            if unexplained == 0 { synced.mismatch.remove(&slot); continue; }
            let passes = synced.mismatch.get(&slot).map_or(0, |m| m.0) + 1;
            let e = entries[0];
            synced.mismatch.insert(slot, (passes, Alert { batch: e.batch.clone(), account: e.account.clone(), display: e.display.clone(), urgent: true,
                message: format!("Broker holds {unexplained} less than the app expects, with no order to explain it. Stop-loss left in place: check the position.") }));
        }
        Ok(())
    }

    /// No stop-loss or target may cover more than its leg still holds. Repeated until the broker accepts.
    async fn trim_exits(&self, a: &Account, orders: &[OrderRow], only: Option<&HashSet<i64>>) -> Result<()> {
        for e in orders.iter().filter(|o| o.role == "ENTRY" && o.outside > 0 && only.is_none_or(|ids| ids.contains(&o.id))) {
            let held = open(e, orders);
            if held == 0 && alive(e) && !e.broker_order_id.is_empty() { self.change(a, e, None).await; }
            let stops: Vec<&OrderRow> = orders.iter().filter(|o| o.role == "SL" && o.parent_tag == e.tag).collect();
            let target = |sl: &OrderRow| orders.iter().find(|t| t.role == "TGT" && t.parent_tag == e.tag && t.tag[1..] == sl.tag[1..]);
            let done = |sl: &OrderRow| sl.filled + target(sl).map_or(0, |t| t.filled);
            let unbought = |sl: &OrderRow| (sl.quantity - done(sl)).max(0);
            let mut excess = stops.iter().filter(|s| alive(s)).map(|s| unbought(s)).sum::<i64>() - held;
            for &sl in stops.iter().filter(|s| alive(s)) {
                let cut = excess.min(unbought(sl)).max(0);
                // Without the broker's id there is nothing to act on yet; a later pass does it.
                if cut == 0 || sl.broker_order_id.is_empty() { continue; }
                let total = sl.quantity - cut;
                let quantity = (total > done(sl)).then_some(total);
                if !self.change(a, sl, quantity).await { continue; }
                excess -= cut;
                self.db.set_quantity(sl.id, total)?;
                if let Some(t) = target(sl).filter(|t| alive(t) && !t.broker_order_id.is_empty()) {
                    if self.change(a, t, quantity).await { self.db.set_quantity(t.id, total)?; }
                }
            }
            // A rejected or cancelled stop-loss asks for attention only while something is still unprotected.
            let mut unprotected = (held - stops.iter().filter(|s| alive(s)).map(|s| unbought(s)).sum::<i64>()).max(0);
            for sl in stops.iter().filter(|s| !alive(s)) {
                let keep = unprotected.min(unbought(sl));
                unprotected -= keep;
                if keep < unbought(sl) { self.db.set_quantity(sl.id, done(sl) + keep)?; }
            }
        }
        Ok(())
    }

    /// Cancels the order, or sets its total quantity. True if the broker accepted.
    async fn change(&self, a: &Account, o: &OrderRow, quantity: Option<i64>) -> bool {
        let result = async {
            match quantity {
                None => { self.brokers.limits.acquire_urgent(&a.broker, a.id).await?; self.brokers.cancel(a, o).await }
                Some(quantity) => { self.brokers.limits.acquire_urgent(&a.broker, a.id).await?; self.brokers.modify(a, &OrderRow { quantity, ..o.clone() }).await }
            }
        }.await;
        if let Err(e) = &result { tracing::warn!("{} {}: could not update the {} order: {e}", a.name, o.symbol, o.role); }
        self.changed.notify_one();
        result.is_ok()
    }

    /// Positions that differ from the app's for a reason it cannot see.
    pub fn sync_alerts(&self) -> Vec<Alert> {
        self.synced.lock().unwrap().mismatch.values().filter(|m| m.0 >= 3).map(|m| m.1.clone()).collect()
    }
}
