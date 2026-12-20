//! Sell baskets with a stop-loss and an optional target on every fill. Design notes: docs/BASKET.md
use crate::{db::{Account, OrderRow, FINAL}, engine::{leg_for, row, sized_lots, slices, Engine, PlanLine, Ticket}, instruments::{Instrument, SCALE}};
use crate::{engine::check_price, feed::Depth, limits::Api};
use anyhow::{bail, Context, Result};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use std::{collections::{HashMap, HashSet}, sync::Arc, time::{Duration, Instant}};

pub const MAX_LEGS: usize = 20;
const PLAN_TTL: Duration = Duration::from_secs(30);
pub(crate) const RETRIED: &str = "[retried] ";
/// A cancel or resize that the broker has not confirmed is sent again only after this long.
const SETTLE_AGAIN: Duration = Duration::from_secs(3);
/// Depth older than this is not used to price an order.
const DEPTH_FRESH: Duration = Duration::from_secs(10);
/// An entry priced from the market that has not filled is moved again after this long, this many times.
const CHASE_EVERY: Duration = Duration::from_millis(700);
const CHASES: usize = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SlMode {
    /// Percent away from the fill price: above it for a stop-loss, below it for a target.
    #[default]
    Percent,
    /// Points away from the fill price.
    Points,
    /// Exact trigger price.
    Price,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LegSpec {
    pub instrument_id: String,
    pub lots: i64,
    #[serde(default = "sell")] pub side: String,
    /// Limit price. 0 = take it from the market depth when sending. Above 0 with `market` it is never crossed.
    #[serde(default)] pub price: f64,
    /// Price from the market depth.
    #[serde(default)] pub market: bool,
    /// With `market`: how many points past the best price the order may go.
    #[serde(default)] pub max_slip: f64,
    pub sl_mode: SlMode,
    pub sl_value: f64,
    /// Points between the stop trigger and its buy limit.
    pub sl_gap: f64,
    #[serde(default)] pub target_mode: SlMode,
    /// 0 means no target.
    #[serde(default)] pub target_value: f64,
}

fn sell() -> String { "SELL".into() }

impl LegSpec {
    fn from_market(&self) -> bool { self.market || self.price <= 0.0 }
    fn long(&self) -> bool { self.side == "BUY" }
}

/// Limit price for an entry that should fill at once. It goes to the level where `need` is available, plus one tick,
/// but never more than `max_slip` past `anchor` (the best price when first sent) nor past the user's own price.
/// The exchange still fills against the best prices first; the limit only says how far it may walk.
pub fn market_price(long: bool, depth: &Depth, need: i64, anchor: Option<f64>, max_slip: f64, own: f64, tick: i64) -> Option<f64> {
    let levels = if long { &depth.asks } else { &depth.bids };
    let best = levels.first()?.0;
    let mut left = need;
    let reach = levels.iter().find(|l| { left -= l.1; left <= 0 }).unwrap_or(levels.last()?).0;
    let step = tick as f64 / SCALE;
    let anchor = anchor.unwrap_or(best);
    let mut price = if long { (reach + step).min(anchor + max_slip) } else { (reach - step).max(anchor - max_slip) };
    if own > 0.0 { price = if long { price.min(own) } else { price.max(own) }; }
    Some(if long { round_down(price, tick) } else { round_up(price.max(step), tick) })
}

#[derive(Clone, Debug, Deserialize)]
pub struct BasketTicket {
    pub product: String,
    pub legs: Vec<LegSpec>,
    pub account_ids: Vec<i64>,
}

/// Saved on each entry order, so stops can be placed without the plan or the instrument list.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SlRule {
    pub mode: SlMode,
    pub value: f64,
    pub gap: f64,
    /// Tick size in instruments::SCALE units.
    pub tick: i64,
    #[serde(default)] pub target_mode: SlMode,
    #[serde(default)] pub target_value: f64,
    /// true = the entry was a buy, so the stop-loss is below it and the target above.
    #[serde(default)] pub long: bool,
    /// Market data key "exchange type|token" of the contract, for watching the stop-loss. Empty if the feed has none.
    #[serde(default)] pub feed: String,
}

/// Limit price of the target: below a sell, above a buy, rounded in the user's favour. None if the leg has no target.
pub fn target_price(rule: &SlRule, filled_at: f64) -> Option<f64> {
    if rule.target_value <= 0.0 { return None; }
    let sign = if rule.long { 1.0 } else { -1.0 };
    let raw = match rule.target_mode {
        SlMode::Percent => filled_at * (1.0 + sign * rule.target_value / 100.0),
        SlMode::Points => filled_at + sign * rule.target_value,
        SlMode::Price => rule.target_value,
    };
    Some(if rule.long { round_up(raw, rule.tick) } else { round_down(raw, rule.tick) })
}

fn round_down(price: f64, tick: i64) -> f64 {
    ((price * SCALE).round() as i64 / tick * tick).max(tick) as f64 / SCALE
}

fn round_up(price: f64, tick: i64) -> f64 {
    let scaled = (price * SCALE).round() as i64;
    ((scaled + tick - 1) / tick * tick) as f64 / SCALE
}

/// (trigger, limit) of the stop-loss: a buy above a sell, or a sell below a buy.
pub fn stop_prices(rule: &SlRule, filled_at: f64) -> (f64, f64) {
    let sign = if rule.long { -1.0 } else { 1.0 };
    let raw = match rule.mode {
        SlMode::Percent => filled_at * (1.0 + sign * rule.value / 100.0),
        SlMode::Points => filled_at + sign * rule.value,
        SlMode::Price => rule.value,
    };
    if rule.long {
        let trigger = round_down(raw, rule.tick);
        return (trigger, round_down(trigger - rule.gap, rule.tick));
    }
    let trigger = round_up(raw, rule.tick);
    (trigger, round_up(trigger + rule.gap, rule.tick))
}

#[derive(Clone, Debug, Serialize)]
pub struct BasketLine {
    pub account_id: i64,
    pub account: String,
    pub legs: Vec<PlanLine>,
    pub required: f64,
    pub available: f64,
    /// Margin needed if every bought (hedge) leg is closed by its stop-loss while the sold legs stay open.
    pub stop_margin: f64,
    /// Money lost if every leg's stop-loss fills at its limit.
    pub stop_loss: f64,
    pub skip_reason: String,
}

pub(crate) struct Chase {
    pub instrument_id: String,
    pub key: (u8, String),
    pub long: bool,
    pub anchor: f64,
    pub max_slip: f64,
    pub own: f64,
    pub tick: i64,
    pub per_lot: i64,
}

fn depth_key(i: &Instrument) -> Option<(u8, String)> {
    Some((crate::feed::exchange_type(&i.exchange)?, i.angel.as_ref()?.token.clone()))
}

pub struct BasketPlan {
    made: Instant,
    product: String,
    legs: Vec<(LegSpec, Instrument)>,
    lines: Vec<BasketLine>,
}

fn entry_ticket(product: &str, spec: &LegSpec) -> Ticket {
    Ticket { instrument_id: spec.instrument_id.clone(), side: spec.side.clone(), product: product.into(), order_type: "LIMIT".into(),
        price: spec.price, trigger_price: 0.0, lots: spec.lots, exit: false, account_ids: vec![] }
}

/// What still needs a stop-loss, and why the user might need to step in.
#[derive(Clone, Debug, Serialize)]
pub struct Alert {
    pub batch: String,
    pub account: String,
    pub display: String,
    pub message: String,
    /// Shown in red: a position may be losing money now.
    pub urgent: bool,
}

/// The stop-losses and targets of each entry sell.
fn by_parent(all: &[OrderRow]) -> HashMap<&str, Vec<&OrderRow>> {
    let mut map: HashMap<&str, Vec<&OrderRow>> = HashMap::new();
    for o in all.iter().filter(|o| o.role == "SL" || o.role == "TGT") {
        map.entry(o.parent_tag.as_str()).or_default().push(o);
    }
    map
}

fn dead(o: &OrderRow) -> bool { o.status == "REJECTED" || o.status == "CANCELLED" }
fn alive(o: &OrderRow) -> bool { !FINAL.contains(&o.status.as_str()) }

/// A stop-loss and its target are a pair: their tags differ only in the first letter.
fn target_of<'a>(mine: &[&'a OrderRow], sl: &OrderRow) -> Option<&'a OrderRow> {
    mine.iter().copied().find(|o| o.role == "TGT" && o.tag[1..] == sl.tag[1..])
}

/// How much of a stop-loss's quantity has been bought back, by it or by its target.
fn bought(mine: &[&OrderRow], sl: &OrderRow) -> i64 {
    sl.filled + target_of(mine, sl).map_or(0, |t| t.filled)
}

/// Sold quantity that has a stop-loss resting or in flight, or is already bought back.
fn covered(mine: &[&OrderRow]) -> i64 {
    mine.iter().filter(|o| o.role == "SL")
        .map(|sl| if dead(sl) { bought(mine, sl).min(sl.quantity) } else { sl.quantity }).sum()
}

/// A dead stop is never replaced automatically; that would loop on a rejection or undo a user's cancel.
fn blocked(mine: &[&OrderRow]) -> bool {
    mine.iter().any(|o| o.role == "SL" && dead(o) && bought(mine, o) < o.quantity && !o.message.starts_with(RETRIED))
}

pub fn alerts(all: &[OrderRow]) -> Vec<Alert> {
    let exits = by_parent(all);
    let mut out = Vec::new();
    let mut add = |o: &OrderRow, message: String| out.push(Alert { batch: o.batch.clone(), account: o.account.clone(), display: o.display.clone(), message, urgent: false });
    for o in all {
        let mine = |tag: &str| exits.get(tag).map(Vec::as_slice).unwrap_or_default();
        if o.role == "ENTRY" {
            if o.status == "UNKNOWN" { add(o, "Entry outcome unknown. Check the broker app.".into()); }
            let twice = o.outside + mine(&o.tag).iter().map(|x| x.filled).sum::<i64>() - o.filled;
            if o.outside > 0 && twice > 0 { add(o, format!("Closed TWICE, at the broker and by the stop-loss or target: {twice} too many. Check the position now.")); }
            let bare = o.filled - o.outside - covered(mine(&o.tag));
            if bare > 0 && blocked(mine(&o.tag)) { add(o, format!("NO STOP-LOSS on {bare} filled. Retry it or close the position.")); }
        }
        if o.role == "SL" {
            if o.status == "UNKNOWN" { add(o, "Stop-loss outcome unknown. Check the broker app.".into()); }
            let extra = bought(mine(&o.parent_tag), o) - o.quantity;
            if extra > 0 { add(o, format!("Target AND stop-loss both bought: {extra} too many. Check the position.")); }
        }
        if o.role == "TGT" && o.status == "UNKNOWN" { add(o, "Target outcome unknown. Check the broker app.".into()); }
    }
    let mut legs: std::collections::BTreeMap<(&str, i64), Vec<&OrderRow>> = Default::default();
    for o in all.iter().filter(|o| o.role == "ENTRY") { legs.entry((o.batch.as_str(), o.account_id)).or_default().push(o); }
    for group in legs.values() {
        let Some(bad) = group.iter().find(|o| o.status == "REJECTED") else { continue };
        let partly = group.iter().any(|o| o.filled > 0 || alive(o));
        let message = if partly {
            format!("ONLY PART OF THE BASKET WAS PLACED. {} {} was refused: {}", bad.side, bad.display, bad.message)
        } else {
            format!("Basket not placed. {} {}: {}", bad.side, bad.display, bad.message)
        };
        out.push(Alert { batch: bad.batch.clone(), account: bad.account.clone(), display: bad.display.clone(), message, urgent: partly });
    }
    for a in &mut out { a.urgent |= a.message.starts_with("NO STOP-LOSS") || a.message.starts_with("Closed TWICE") || a.message.contains("outcome unknown"); }
    out
}

/// What keeps a target and its stop-loss from buying the same quantity twice.
#[derive(Debug)]
pub(crate) enum Settle {
    Cancel(OrderRow),
    /// The order with its new total quantity.
    Resize(OrderRow),
}

/// The target goes when its stop-loss is gone or done, the stop-loss goes when the target has filled,
/// and a part fill on one shrinks the other.
fn settlements(all: &[OrderRow]) -> Vec<Settle> {
    let exits = by_parent(all);
    let mut out = Vec::new();
    for mine in exits.values() {
        for &sl in mine.iter().filter(|o| o.role == "SL") {
            let Some(target) = target_of(mine, sl) else { continue };
            if alive(target) && !alive(sl) {
                out.push(Settle::Cancel(target.clone()));
            } else if alive(sl) && target.status == "COMPLETE" {
                out.push(Settle::Cancel(sl.clone()));
            } else if alive(sl) && alive(target) {
                for (other, filled) in [(sl, target.filled), (target, sl.filled)] {
                    if filled > 0 { out.push(Settle::Resize(OrderRow { quantity: sl.quantity - filled, ..other.clone() })); }
                }
            }
        }
    }
    out
}

impl Engine {
    async fn basket_line(&self, legs: &[(LegSpec, Instrument)], product: &str, fresh: bool, a: &Account) -> BasketLine {
        let mut line = BasketLine { account_id: a.id, account: a.name.clone(), legs: vec![], required: 0.0, available: 0.0, stop_margin: 0.0, stop_loss: 0.0, skip_reason: String::new() };
        if let Err(e) = self.size_basket(legs, product, fresh, a, &mut line).await {
            line.skip_reason = e.to_string();
        }
        line
    }

    /// All legs or none: one unusable leg skips the whole account.
    async fn size_basket(&self, legs: &[(LegSpec, Instrument)], product: &str, fresh: bool, a: &Account, line: &mut BasketLine) -> Result<()> {
        if !a.enabled { bail!("account is switched off"); }
        if !a.logged_in() { bail!("not logged in today"); }
        let mut probes = Vec::new();
        for (spec, i) in legs {
            let Some(leg) = leg_for(i, &a.broker) else { bail!("this broker does not list {}", i.display) };
            self.check_live(a, i, fresh)?;
            let lots = sized_lots(spec.lots, a.multiplier);
            if lots == 0 { bail!("multiplier gives less than one lot of {}", i.display); }
            let plan = PlanLine { account_id: a.id, account: i.display.clone(), side: spec.side.clone(), price: if spec.market { 0.0 } else { spec.price }, lots, symbol: leg.symbol.clone(),
                token: leg.token.clone(), qty_per_lot: leg.qty_per_lot, quantity: lots * leg.qty_per_lot,
                slices: slices(lots, leg.qty_per_lot, i.max_lots_per_order), available: 0.0, required: 0.0, skip_reason: String::new() };
            if plan.slices.len() > 10 { bail!("more than 10 slices for {}; reduce the lots", i.display); }
            probes.push(row(&entry_ticket(product, spec), i, a, "", &plan, plan.quantity));
            line.legs.push(plan);
        }
        // Every sell needs a stop-loss later, and with a target also the target and one cancel.
        let needed: usize = line.legs.iter().zip(legs).map(|(l, (spec, _))| l.slices.len() * if spec.target_value > 0.0 { 4 } else { 2 }).sum();
        if self.brokers.limits.orders_left(&a.broker, a.id) < needed { bail!("broker order limit is nearly used up"); }
        // With hedges in the basket, the broker is also asked what the sold legs need on their own.
        let sold: Vec<OrderRow> = probes.iter().filter(|o| o.side == "SELL").cloned().collect();
        let hedged = !sold.is_empty() && sold.len() < probes.len();
        let ask = || async { tokio::try_join!(self.brokers.verify_ip(a), self.funds_for_preview(a, &legs[0].1.exchange),
            self.brokers.basket_margin(a, &probes), async { if hedged { self.brokers.basket_margin(a, &sold).await } else { Ok(0.0) } }) };
        let (_, available, required, without_hedge) = match ask().await {
            Err(e) if crate::engine::rate_limited(&e.to_string()) => { tokio::time::sleep(Duration::from_millis(1100)).await; ask().await? }
            reply => reply?,
        };
        (line.available, line.required) = (available, required);
        line.stop_margin = without_hedge.max(required);
        line.stop_loss = probes.iter().zip(legs).map(|(o, (spec, i))| {
            let rule = SlRule { mode: spec.sl_mode, value: spec.sl_value, gap: spec.sl_gap, tick: i.tick_size,
                target_mode: spec.target_mode, target_value: spec.target_value, long: spec.long(), feed: String::new() };
            (stop_prices(&rule, o.price).1 - o.price).abs() * o.quantity as f64
        }).sum();
        if line.required > self.usable(line.available) { bail!("not enough margin for the whole basket"); }
        Ok(())
    }

    pub async fn preview_basket(&self, t: BasketTicket, instruments: Vec<Instrument>, fresh: bool) -> Result<(String, Vec<BasketLine>)> {
        if t.legs.is_empty() || t.legs.len() > MAX_LEGS { bail!("a basket has 1 to {MAX_LEGS} legs"); }
        let mut t = t;
        // Market-priced legs get today's price as a stand-in for the checks and margin; the real one is taken at send.
        let mut own = Vec::new();
        let depths = join_all(t.legs.iter().zip(&instruments).map(|(spec, i)| {
            let wanted = spec.from_market();
            async move { if wanted { Some(self.wait_depth(i).await) } else { None } }
        })).await;
        for ((spec, i), depth) in t.legs.iter_mut().zip(&instruments).zip(depths) {
            if !["BUY", "SELL"].contains(&spec.side.as_str()) { bail!("{}: side must be BUY or SELL", i.display); }
            own.push(spec.price.max(0.0));
            if !spec.from_market() { continue; }
            if !(spec.max_slip.is_finite() && spec.max_slip >= 0.0) { bail!("{}: slippage cannot be negative", i.display); }
            if spec.price > 0.0 { check_price(i, spec.price)?; }
            spec.market = true;
            let depth = depth.context("no market depth")??;
            spec.price = market_price(spec.long(), &depth, 1, None, spec.max_slip, 0.0, i.tick_size).context("no price in the market")?;
        }
        let mut seen = std::collections::HashSet::new();
        for (spec, i) in t.legs.iter().zip(&instruments) {
            entry_ticket(&t.product, spec).validate(i)?;
            if !seen.insert(&i.id) { bail!("{} is in the basket twice", i.display); }
            // One margin figure per account only works within one pool of funds.
            if (i.exchange == "MCX") != (instruments[0].exchange == "MCX") { bail!("do not mix MCX with other exchanges in one basket"); }
            if !(spec.sl_value.is_finite() && spec.sl_value > 0.0) { bail!("{}: stop-loss value must be positive", i.display); }
            if !(spec.sl_gap.is_finite() && spec.sl_gap > 0.0) { bail!("{}: stop-loss limit gap must be positive", i.display); }
            if !(spec.target_value.is_finite() && spec.target_value >= 0.0) { bail!("{}: target value cannot be negative", i.display); }
            // Whichever exit is below the entry must stay above zero.
            let too_far = |mode: SlMode, value: f64| match mode { SlMode::Percent => value >= 100.0, _ => value >= spec.price };
            if spec.long() {
                if spec.sl_mode != SlMode::Price && too_far(spec.sl_mode, spec.sl_value) { bail!("{}: stop-loss must stay above zero", i.display); }
                if spec.sl_mode == SlMode::Price && spec.sl_value >= spec.price { bail!("{}: stop-loss trigger must be below the buy price", i.display); }
                if spec.target_value > 0.0 && spec.target_mode == SlMode::Price && spec.target_value <= spec.price {
                    bail!("{}: target must be above the buy price", i.display);
                }
            } else {
                if spec.sl_mode == SlMode::Price && spec.sl_value <= spec.price { bail!("{}: stop-loss trigger must be above the sell price", i.display); }
                if spec.target_value > 0.0 && too_far(spec.target_mode, spec.target_value) { bail!("{}: target must be below the sell price and above zero", i.display); }
            }
        }
        let accounts = self.db.accounts()?;
        let chosen: Vec<&Account> = accounts.iter().filter(|a| t.account_ids.contains(&a.id)).collect();
        if chosen.is_empty() { bail!("select at least one account"); }
        let mut legs: Vec<(LegSpec, Instrument)> = t.legs.into_iter().zip(instruments).collect();
        let lines = join_all(chosen.iter().map(|a| self.basket_line(&legs, &t.product, fresh, a))).await;
        // The plan keeps the user's own price (0 = none), not the stand-in.
        for ((spec, _), own) in legs.iter_mut().zip(own) { if spec.market { spec.price = own; } }
        let plan_id = uuid::Uuid::new_v4().to_string();
        let mut plans = self.baskets.lock().unwrap();
        plans.retain(|_, p| p.made.elapsed() < PLAN_TTL);
        plans.insert(plan_id.clone(), BasketPlan { made: Instant::now(), product: t.product, legs, lines: lines.clone() });
        Ok((plan_id, lines))
    }

    /// Starts the live depth for a contract and returns it once a fresh one is there.
    async fn wait_depth(&self, i: &Instrument) -> Result<Depth> {
        let key = depth_key(i).with_context(|| format!("{}: no market depth for this contract; type a price", i.display))?;
        self.watching.lock().unwrap().insert(key.clone(), Instant::now());
        for _ in 0..40 {
            if let Some(d) = self.fresh_depth(&key) { return Ok(d); }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        bail!("{}: no live market depth (is an Angel One client logged in and the market open?); type a price", i.display)
    }

    fn fresh_depth(&self, key: &(u8, String)) -> Option<Depth> {
        self.depth.lock().unwrap().get(&format!("{}|{}", key.0, key.1)).filter(|d| d.at.elapsed() < DEPTH_FRESH).cloned()
    }

    /// Sends the entry legs, buys before sells in each account. Stop-losses follow from `protect` as fills arrive.
    pub async fn send_basket(self: &Arc<Self>, plan_id: &str) -> Result<Vec<OrderRow>> {
        let Some(plan) = self.baskets.lock().unwrap().remove(plan_id) else { bail!("preview not found or already sent") };
        if plan.made.elapsed() >= PLAN_TTL { bail!("preview is older than 30 seconds; preview again"); }
        let ready: Vec<&BasketLine> = plan.lines.iter().filter(|l| l.skip_reason.is_empty()).collect();

        // Price every market leg now, for the size of all accounts together, before anything is recorded.
        let mut prices = Vec::new();
        let mut chase = Vec::new();
        for (n, (spec, i)) in plan.legs.iter().enumerate() {
            if !spec.from_market() { prices.push(spec.price); continue; }
            let key = depth_key(i).context("no market depth")?;
            let depth = self.fresh_depth(&key).with_context(|| format!("{}: market depth is stale; preview again", i.display))?;
            let per_lot = i.angel.as_ref().map_or(1, |l| l.qty_per_lot);
            let need = ready.iter().filter_map(|l| l.legs.get(n)).map(|l| l.lots * per_lot).sum();
            let best = if spec.long() { depth.asks[0].0 } else { depth.bids[0].0 };
            let price = market_price(spec.long(), &depth, need, Some(best), spec.max_slip, spec.price, i.tick_size).context("no price in the market")?;
            prices.push(price);
            chase.push(Chase { instrument_id: i.id.clone(), key, long: spec.long(), anchor: best, max_slip: spec.max_slip,
                own: spec.price, tick: i.tick_size, per_lot });
        }

        let accounts = self.db.accounts()?;
        let mut per_account = Vec::new();
        for line in &ready {
            let Some(a) = accounts.iter().find(|a| a.id == line.account_id && a.enabled) else { continue };
            let mut jobs = Vec::new();
            for (n, (leg, (spec, i))) in line.legs.iter().zip(&plan.legs).enumerate() {
                let rule = serde_json::to_string(&SlRule { mode: spec.sl_mode, value: spec.sl_value, gap: spec.sl_gap, tick: i.tick_size,
                    target_mode: spec.target_mode, target_value: spec.target_value, long: spec.long(),
                    feed: depth_key(i).map_or(String::new(), |(e, token)| format!("{e}|{token}")) })?;
                for &quantity in &leg.slices {
                    let mut o = row(&entry_ticket(&plan.product, spec), i, a, plan_id, leg, quantity);
                    o.price = prices[n];
                    o.role = "ENTRY".into();
                    o.sl_rule = rule.clone();
                    jobs.push((a.clone(), o));
                }
            }
            per_account.push((Some(((a.id, plan.legs[0].1.exchange == "MCX"), line.required)), jobs));
        }
        let existing = self.db.orders()?;
        for (_, jobs) in &per_account {
            if let Some((a, _)) = jobs.first() { self.note_holding(a.id, &jobs.iter().map(|j| j.1.clone()).collect::<Vec<_>>(), &existing); }
        }
        self.db.insert_orders(per_account.iter_mut().flat_map(|p| p.1.iter_mut()).map(|j| &mut j.1)).await?;
        let streamed = self.order_streams.lock().unwrap().clone();
        // Alongside the sending, only where no live stream has been keeping count: what was already traded today is not a close of this basket.
        for a in per_account.iter().filter_map(|(_, jobs): &(_, Vec<(Account, OrderRow)>)| jobs.first().map(|j| j.0.clone())).filter(|a| !streamed.contains(&a.id)) {
            let engine = self.clone();
            tokio::spawn(async move {
                if let Err(e) = engine.note_earlier_trades(&a).await { tracing::warn!("{}: could not read the order book: {e}", a.name); }
            });
        }
        if !chase.is_empty() {
            let (engine, batch) = (self.clone(), plan_id.to_string());
            tokio::spawn(async move {
                for _ in 0..CHASES {
                    tokio::time::sleep(CHASE_EVERY).await;
                    if !engine.brokers.is_live() && !engine.db.accounts().is_ok_and(|a| a.iter().all(|a| a.broker == "fake")) { break; }
                    match engine.chase(&batch, &chase).await {
                        Ok(true) => {}
                        Ok(false) => break,
                        Err(e) => { tracing::error!("re-pricing failed: {e:#}"); break; }
                    }
                }
            });
        }
        // Accounts run side by side; inside one, the buys (hedges) are accepted before the sells go.
        let sent = join_all(per_account.into_iter().map(|(need, jobs)| self.margin_then_dispatch(need, jobs)))
            .await.into_iter().flatten().collect();
        Ok(sent)
    }

    /// Moves unfilled entries to the current market, still inside their slippage limit. False once none are left open.
    pub(crate) async fn chase(&self, batch: &str, legs: &[Chase]) -> Result<bool> {
        let all = self.db.orders()?;
        let open: Vec<&OrderRow> = all.iter().filter(|o| o.batch == batch && o.role == "ENTRY" && alive(o) && o.status != "UNKNOWN"
            && legs.iter().any(|c| c.instrument_id == o.instrument_id)).collect();
        if open.is_empty() { return Ok(false); }
        let accounts: HashMap<i64, Account> = self.db.accounts_shared()?.iter().filter(|a| a.logged_in()).map(|a| (a.id, a.clone())).collect();
        let mut moves = Vec::new();
        for o in &open {
            let c = legs.iter().find(|c| c.instrument_id == o.instrument_id).context("leg")?;
            let Some(depth) = self.fresh_depth(&c.key) else { continue };
            let need = open.iter().filter(|x| x.instrument_id == c.instrument_id).map(|x| (x.quantity - x.filled) / x.qty_per_lot * c.per_lot).sum();
            let Some(price) = market_price(c.long, &depth, need, Some(c.anchor), c.max_slip, c.own, c.tick) else { continue };
            // Only ever move toward the market; a better price is not a reason to lose the place in the queue.
            let toward = if c.long { price > o.price } else { price < o.price };
            if toward && !o.broker_order_id.is_empty() && accounts.contains_key(&o.account_id) { moves.push(OrderRow { price, ..(*o).clone() }); }
        }
        join_all(moves.iter().map(|o| { let accounts = &accounts; async move {
            let a = &accounts[&o.account_id];
            let result = match self.brokers.limits.acquire(&a.broker, a.id, Api::Order).await {
                Err(e) => Err(e),
                Ok(()) => match self.brokers.modify(a, o).await { Ok(()) => self.db.set_prices(o.id, o.price, o.trigger_price), e => e },
            };
            if let Err(e) = result { tracing::warn!("{} {}: could not re-price: {e}", a.name, o.symbol); }
        }})).await;
        Ok(true)
    }

    /// An account that is logged out gets no stop-loss placed, changed or cancelled: said as long as it has
    /// an order open or a position from one.
    pub fn login_alerts(&self, all: &[OrderRow]) -> Vec<Alert> {
        let Ok(accounts) = self.db.accounts_shared() else { return Vec::new() };
        let out: HashSet<i64> = accounts.iter().filter(|a| !a.logged_in()).map(|a| a.id).collect();
        if out.is_empty() { return Vec::new(); }
        let mut exited: HashMap<&str, i64> = HashMap::new();
        for o in all.iter().filter(|o| !o.parent_tag.is_empty()) { *exited.entry(o.parent_tag.as_str()).or_default() += o.filled; }
        let mut first: std::collections::BTreeMap<i64, &OrderRow> = Default::default();
        for o in all.iter().filter(|o| out.contains(&o.account_id)) {
            let held = o.role == "ENTRY" && o.filled - o.outside - exited.get(o.tag.as_str()).copied().unwrap_or(0) > 0;
            if held || alive(o) { first.entry(o.account_id).or_insert(o); }
        }
        first.values().map(|o| Alert { batch: o.batch.clone(), account: o.account.clone(), display: o.display.clone(), urgent: true,
            message: "NOT LOGGED IN: its stop-losses are not being placed or watched. Log in again, or manage it in the broker app.".into() }).collect()
    }

    /// The screen reads the alerts again only when an order of the account is marked as changed.
    pub fn account_changed(&self, id: i64) {
        if let Some(o) = self.db.orders_for(id).first() { self.db.touch(o.id); }
    }

    /// Records a buy stop-loss (and target) for every sold quantity that has none, and returns them to be sent.
    /// `only` limits the look to some accounts; None is all of them.
    pub(crate) async fn stops_needed(&self, only: Option<&HashSet<i64>>) -> Result<Vec<(Account, OrderRow)>> {
        let _one = self.protecting.lock().await; // two runs at once would record two stops
        let all = match only { Some(accounts) => self.db.orders_of(accounts), None => self.db.orders()? };
        let exits = by_parent(&all);
        let accounts: HashMap<i64, Account> = self.db.accounts_shared()?.iter().filter(|a| a.logged_in()).map(|a| (a.id, a.clone())).collect();
        let mut jobs = Vec::new();
        for e in all.iter().filter(|o| o.role == "ENTRY") {
            let mine = exits.get(e.tag.as_str()).map(Vec::as_slice).unwrap_or_default();
            let bare = e.filled - e.outside - covered(mine);
            // A target left over from a dead stop must be gone first, or there would be two.
            let leftover = mine.iter().any(|sl| sl.role == "SL" && dead(sl) && target_of(mine, sl).is_some_and(alive));
            if bare <= 0 || blocked(mine) || leftover { continue; }
            let Some(a) = accounts.get(&e.account_id) else { continue };
            let rule: SlRule = serde_json::from_str(&e.sl_rule)?;
            let sold_at = if e.avg_price > 0.0 { e.avg_price } else { e.price };
            let (trigger, limit) = stop_prices(&rule, sold_at);
            let mut sl = e.clone();
            sl.id = 0;
            sl.created = crate::engine::now_stamp();
            sl.tag = crate::engine::new_tag('s');
            sl.broker_order_id.clear();
            sl.role = "SL".into();
            sl.parent_tag = e.tag.clone();
            sl.side = if rule.long { "SELL" } else { "BUY" }.into();
            sl.order_type = "SL".into();
            sl.quantity = bare;
            sl.price = limit;
            sl.trigger_price = trigger;
            sl.status = "SENDING".into();
            sl.filled = 0;
            sl.avg_price = 0.0;
            sl.message.clear();
            let target = target_price(&rule, sold_at).map(|price| OrderRow { tag: format!("g{}", &sl.tag[1..]), role: "TGT".into(),
                order_type: "LIMIT".into(), price, trigger_price: 0.0, ..sl.clone() });
            jobs.push((a.clone(), sl)); // the stop-loss always goes first
            if let Some(target) = target { jobs.push((a.clone(), target)); }
        }
        // Counted as cover once recorded, so never doubled.
        self.db.insert_orders(jobs.iter_mut().map(|j| &mut j.1)).await?;
        Ok(jobs)
    }

    /// Cancels or resizes the other half of a target / stop-loss pair. Returns what was tried.
    pub(crate) async fn settle(&self, only: Option<&HashSet<i64>>) -> Result<Vec<Settle>> {
        let all = match only { Some(accounts) => self.db.orders_of(accounts), None => self.db.orders()? };
        if settlements(&all).is_empty() { return Ok(Vec::new()); }
        let accounts: HashMap<i64, Account> = self.db.accounts_shared()?.iter().filter(|a| a.logged_in()).map(|a| (a.id, a.clone())).collect();
        let due: Vec<Settle> = {
            let mut tried = self.settling.lock().unwrap();
            tried.retain(|_, at| at.elapsed() < SETTLE_AGAIN);
            settlements(&all).into_iter().filter(|s| {
                let (o, size) = match s { Settle::Cancel(o) => (o, 0), Settle::Resize(o) => (o, o.quantity) };
                // Without the broker's id there is nothing to act on yet; it is picked up on a later pass.
                !o.broker_order_id.is_empty() && accounts.contains_key(&o.account_id) && tried.insert((o.id, size), Instant::now()).is_none()
            }).collect()
        };
        join_all(due.iter().map(|s| { let accounts = &accounts; async move {
            let (Settle::Cancel(o) | Settle::Resize(o)) = s;
            let a = &accounts[&o.account_id];
            let result = match self.brokers.limits.acquire_urgent(&a.broker, a.id).await {
                Err(e) => Err(e),
                Ok(()) => match s {
                    Settle::Cancel(_) => self.brokers.cancel(a, o).await,
                    Settle::Resize(_) => self.brokers.modify(a, o).await,
                },
            };
            if let Err(e) = result { tracing::warn!("{} {}: could not update the {} order: {e}", a.name, o.symbol, o.role); }
        }})).await;
        Ok(due)
    }

    /// Places every missing stop-loss and waits for the replies.
    pub async fn protect(self: &Arc<Self>) -> Result<Vec<OrderRow>> {
        let jobs = self.stops_needed(None).await?;
        Ok(self.dispatch(jobs).await)
    }

    /// Lets `protect` try again after a rejected or cancelled stop-loss.
    pub async fn retry_stops(self: &Arc<Self>, batch: &str) -> Result<Vec<OrderRow>> {
        {
            let _one = self.protecting.lock().await;
            for o in self.db.orders()?.into_iter().filter(|o| o.batch == batch && o.role == "SL" && dead(o) && !o.message.starts_with(RETRIED)) {
                self.db.set_message(o.id, &format!("{RETRIED}{}", o.message))?;
            }
        }
        self.protect().await
    }

    /// One pass of the watcher: read fills, then cover them.
    #[cfg(test)]
    pub async fn watch_once(self: &Arc<Self>) -> Result<Vec<String>> {
        let errors = self.refresh().await?;
        self.protect().await?;
        self.settle(None).await?;
        Ok(errors)
    }


}
