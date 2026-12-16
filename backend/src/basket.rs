//! Sell baskets with protective stop-losses. Design notes: docs/BASKET.md
use crate::{db::{Account, OrderRow}, engine::{leg_for, row, sized_lots, slices, Engine, PlanLine, Ticket}, instruments::{Instrument, SCALE}};
use anyhow::{bail, Result};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc, time::{Duration, Instant}};

pub const MAX_LEGS: usize = 20;
const PLAN_TTL: Duration = Duration::from_secs(30);
const RETRIED: &str = "[retried] ";

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SlMode {
    /// Percent above the fill price.
    Percent,
    /// Points above the fill price.
    Points,
    /// Exact trigger price.
    Price,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LegSpec {
    pub instrument_id: String,
    pub lots: i64,
    /// Sell limit price.
    pub price: f64,
    pub sl_mode: SlMode,
    pub sl_value: f64,
    /// Points between the stop trigger and its buy limit.
    pub sl_gap: f64,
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
}

fn round_up(price: f64, tick: i64) -> f64 {
    let scaled = (price * SCALE).round() as i64;
    ((scaled + tick - 1) / tick * tick) as f64 / SCALE
}

/// (trigger, limit) of the buy stop-loss for a short sold at `sold_at`.
pub fn stop_prices(rule: &SlRule, sold_at: f64) -> (f64, f64) {
    let raw = match rule.mode {
        SlMode::Percent => sold_at * (1.0 + rule.value / 100.0),
        SlMode::Points => sold_at + rule.value,
        SlMode::Price => rule.value,
    };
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
    pub skip_reason: String,
}

pub struct BasketPlan {
    made: Instant,
    product: String,
    legs: Vec<(LegSpec, Instrument)>,
    lines: Vec<BasketLine>,
}

fn entry_ticket(product: &str, spec: &LegSpec) -> Ticket {
    Ticket { instrument_id: spec.instrument_id.clone(), side: "SELL".into(), product: product.into(), order_type: "LIMIT".into(),
        price: spec.price, trigger_price: 0.0, lots: spec.lots, exit: false, account_ids: vec![] }
}

/// What still needs a stop-loss, and why the user might need to step in.
#[derive(Debug, Serialize)]
pub struct Alert {
    pub batch: String,
    pub account: String,
    pub display: String,
    pub message: String,
}

fn by_parent(all: &[OrderRow]) -> HashMap<&str, Vec<&OrderRow>> {
    let mut map: HashMap<&str, Vec<&OrderRow>> = HashMap::new();
    for o in all.iter().filter(|o| o.role == "SL") {
        map.entry(o.parent_tag.as_str()).or_default().push(o);
    }
    map
}

fn dead(o: &OrderRow) -> bool { o.status == "REJECTED" || o.status == "CANCELLED" }

/// Quantity that has a stop-loss resting, in flight, or already executed.
fn covered(stops: &[&OrderRow]) -> i64 {
    stops.iter().map(|o| if dead(o) { o.filled } else { o.quantity }).sum()
}

/// A dead stop is never replaced automatically; that would loop on a rejection or undo a user's cancel.
fn blocked(stops: &[&OrderRow]) -> bool {
    stops.iter().any(|o| dead(o) && o.filled < o.quantity && !o.message.starts_with(RETRIED))
}

pub fn alerts(all: &[OrderRow]) -> Vec<Alert> {
    let stops = by_parent(all);
    let mut out = Vec::new();
    let mut add = |o: &OrderRow, message: String| out.push(Alert { batch: o.batch.clone(), account: o.account.clone(), display: o.display.clone(), message });
    for o in all {
        if o.role == "ENTRY" {
            if o.status == "UNKNOWN" { add(o, "Sell outcome unknown. Check the broker app.".into()); }
            let mine = stops.get(o.tag.as_str()).map(Vec::as_slice).unwrap_or_default();
            let bare = o.filled - covered(mine);
            if bare > 0 && blocked(mine) { add(o, format!("NO STOP-LOSS on {bare} sold. Retry it or close the position.")); }
        }
        if o.role == "SL" {
            if o.status == "UNKNOWN" { add(o, "Stop-loss outcome unknown. Check the broker app.".into()); }
            // A stop-limit that triggered but did not fill is left as a plain open order.
            if o.status == "OPEN" { add(o, "Stop-loss triggered but NOT filled. Act in the broker app.".into()); }
        }
    }
    out
}

impl Engine {
    async fn basket_line(&self, legs: &[(LegSpec, Instrument)], product: &str, fresh: bool, a: &Account) -> BasketLine {
        let mut line = BasketLine { account_id: a.id, account: a.name.clone(), legs: vec![], required: 0.0, available: 0.0, skip_reason: String::new() };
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
            let plan = PlanLine { account_id: a.id, account: i.display.clone(), side: "SELL".into(), lots, symbol: leg.symbol.clone(),
                token: leg.token.clone(), qty_per_lot: leg.qty_per_lot, quantity: lots * leg.qty_per_lot,
                slices: slices(lots, leg.qty_per_lot, i.max_lots_per_order), available: 0.0, required: 0.0, skip_reason: String::new() };
            if plan.slices.len() > 10 { bail!("more than 10 slices for {}; reduce the lots", i.display); }
            probes.push(row(&entry_ticket(product, spec), i, a, "", &plan, plan.quantity));
            line.legs.push(plan);
        }
        // Every sell needs a stop-loss later, so both must fit in the remaining quota.
        let needed = 2 * line.legs.iter().map(|l| l.slices.len()).sum::<usize>();
        if self.brokers.limits.orders_left(&a.broker, a.id) < needed { bail!("broker order limit is nearly used up"); }
        self.brokers.verify_ip(a).await?;
        line.available = self.brokers.available_margin(a, &legs[0].1.exchange).await?;
        line.required = self.brokers.basket_margin(a, &probes).await?;
        if line.required > line.available { bail!("not enough margin for the whole basket"); }
        Ok(())
    }

    pub async fn preview_basket(&self, t: BasketTicket, instruments: Vec<Instrument>, fresh: bool) -> Result<(String, Vec<BasketLine>)> {
        if t.legs.is_empty() || t.legs.len() > MAX_LEGS { bail!("a basket has 1 to {MAX_LEGS} legs"); }
        let mut seen = std::collections::HashSet::new();
        for (spec, i) in t.legs.iter().zip(&instruments) {
            entry_ticket(&t.product, spec).validate(i)?;
            if !seen.insert(&i.id) { bail!("{} is in the basket twice", i.display); }
            // One margin figure per account only works within one pool of funds.
            if (i.exchange == "MCX") != (instruments[0].exchange == "MCX") { bail!("do not mix MCX with other exchanges in one basket"); }
            if !(spec.sl_value.is_finite() && spec.sl_value > 0.0) { bail!("{}: stop-loss value must be positive", i.display); }
            if !(spec.sl_gap.is_finite() && spec.sl_gap > 0.0) { bail!("{}: stop-loss limit gap must be positive", i.display); }
            if spec.sl_mode == SlMode::Price && spec.sl_value <= spec.price { bail!("{}: stop-loss trigger must be above the sell price", i.display); }
        }
        let accounts = self.db.accounts()?;
        let chosen: Vec<&Account> = accounts.iter().filter(|a| t.account_ids.contains(&a.id)).collect();
        if chosen.is_empty() { bail!("select at least one account"); }
        let legs: Vec<(LegSpec, Instrument)> = t.legs.into_iter().zip(instruments).collect();
        let lines = join_all(chosen.iter().map(|a| self.basket_line(&legs, &t.product, fresh, a))).await;
        let plan_id = uuid::Uuid::new_v4().to_string();
        let mut plans = self.baskets.lock().unwrap();
        plans.retain(|_, p| p.made.elapsed() < PLAN_TTL);
        plans.insert(plan_id.clone(), BasketPlan { made: Instant::now(), product: t.product, legs, lines: lines.clone() });
        Ok((plan_id, lines))
    }

    /// Sends the sell legs. Stop-losses follow from `protect` as fills arrive.
    pub async fn send_basket(self: &Arc<Self>, plan_id: &str) -> Result<Vec<OrderRow>> {
        let Some(plan) = self.baskets.lock().unwrap().remove(plan_id) else { bail!("preview not found or already sent") };
        if plan.made.elapsed() >= PLAN_TTL { bail!("preview is older than 30 seconds; preview again"); }
        let accounts = self.db.accounts()?;
        let mut per_account = Vec::new();
        for line in plan.lines.iter().filter(|l| l.skip_reason.is_empty()) {
            let Some(a) = accounts.iter().find(|a| a.id == line.account_id && a.enabled) else { continue };
            let mut jobs = Vec::new();
            for (leg, (spec, i)) in line.legs.iter().zip(&plan.legs) {
                let rule = serde_json::to_string(&SlRule { mode: spec.sl_mode, value: spec.sl_value, gap: spec.sl_gap, tick: i.tick_size })?;
                for &quantity in &leg.slices {
                    let mut o = row(&entry_ticket(&plan.product, spec), i, a, plan_id, leg, quantity);
                    o.role = "ENTRY".into();
                    o.sl_rule = rule.clone();
                    jobs.push((a.clone(), o));
                }
            }
            per_account.push(jobs);
        }
        let mut jobs: Vec<_> = per_account.into_iter().flatten().collect();
        self.db.insert_orders(jobs.iter_mut().map(|j| &mut j.1))?;
        Ok(self.dispatch(jobs).await)
    }

    /// Records a buy stop-loss for every sold quantity that has none, and returns them to be sent.
    pub(crate) async fn stops_needed(&self) -> Result<Vec<(Account, OrderRow)>> {
        let _one = self.protecting.lock().await; // two runs at once would record two stops
        let all = self.db.orders()?;
        let stops = by_parent(&all);
        let accounts: HashMap<i64, Account> = self.db.accounts()?.into_iter().filter(Account::logged_in).map(|a| (a.id, a)).collect();
        let mut jobs = Vec::new();
        for e in all.iter().filter(|o| o.role == "ENTRY") {
            let mine = stops.get(e.tag.as_str()).map(Vec::as_slice).unwrap_or_default();
            let bare = e.filled - covered(mine);
            if bare <= 0 || blocked(mine) { continue; }
            let Some(a) = accounts.get(&e.account_id) else { continue };
            let rule: SlRule = serde_json::from_str(&e.sl_rule)?;
            let (trigger, limit) = stop_prices(&rule, if e.avg_price > 0.0 { e.avg_price } else { e.price });
            let mut sl = e.clone();
            sl.id = 0;
            sl.created = crate::engine::now_stamp();
            sl.tag = format!("s{}", &uuid::Uuid::new_v4().simple().to_string()[..19]);
            sl.broker_order_id.clear();
            sl.role = "SL".into();
            sl.parent_tag = e.tag.clone();
            sl.side = "BUY".into();
            sl.order_type = "SL".into();
            sl.quantity = bare;
            sl.price = limit;
            sl.trigger_price = trigger;
            sl.status = "SENDING".into();
            sl.filled = 0;
            sl.avg_price = 0.0;
            sl.message.clear();
            jobs.push((a.clone(), sl));
        }
        // Counted as cover once recorded, so never doubled.
        self.db.insert_orders(jobs.iter_mut().map(|j| &mut j.1))?;
        Ok(jobs)
    }

    /// Places every missing stop-loss and waits for the replies.
    pub async fn protect(self: &Arc<Self>) -> Result<Vec<OrderRow>> {
        let jobs = self.stops_needed().await?;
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
        Ok(errors)
    }


}
