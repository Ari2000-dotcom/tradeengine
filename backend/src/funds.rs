//! Each account's free margin, kept in memory so that the check at Send asks the broker nothing.
//! Neither broker pushes margin, so while the screen is open it is read every second in the background, and also
//! just after any order of the account moves. Margin an order has just taken is held back here until a read made
//! after it has come in.
use crate::{db::Account, engine::Engine};
use anyhow::{bail, Result};
use std::{sync::{atomic::Ordering, Arc}, time::{Duration, Instant}};

/// Orders that arrive together are followed by one read.
const SETTLE: Duration = Duration::from_millis(700);
/// An order sent this shortly before a read may not be counted in the broker's answer yet.
const SLACK: Duration = Duration::from_secs(2);
/// How often each account is read while someone is at the screen, and while nobody is.
const EVERY: Duration = Duration::from_secs(1);
const IDLE_EVERY: Duration = Duration::from_secs(60);
/// The screen asks for news at least this often; silent for longer means it is closed.
const WATCHED_FOR: Duration = Duration::from_secs(40);
/// A figure read this recently is used as it is, rather than asked for again.
const FRESH: Duration = Duration::from_secs(2);
/// Older than this at Send means the background reads have been failing: ask before checking.
const STALE: Duration = Duration::from_secs(10);

/// Most margin reads a second in the background, before accounts start taking turns.
const PER_SECOND: usize = 200;
const SLOWEST: u64 = 5;

/// Every how many seconds each account is read, when there are this many.
pub(crate) fn turns(accounts: usize) -> u64 { (accounts.div_ceil(PER_SECOND) as u64).clamp(1, SLOWEST) }

/// (account, commodity pool). Angel One has one pool; Zerodha keeps commodity money apart.
pub type Pool = (i64, bool);

pub struct Funds {
    available: f64,
    read_at: Instant,
    holds: Vec<(Instant, f64)>,
}

impl Funds {
    fn free(&self) -> f64 { self.available - self.holds.iter().map(|h| h.1).sum::<f64>() }
}

impl Engine {
    /// Records what the broker just answered. `asked` is when the question was put to it.
    pub(crate) fn note_funds(&self, pool: Pool, available: f64, asked: Instant) {
        let mut all = self.funds.lock().unwrap();
        let funds = all.entry(pool).or_insert(Funds { available, read_at: asked, holds: Vec::new() });
        if asked < funds.read_at { return; } // an older answer arriving late
        (funds.available, funds.read_at) = (available, asked);
        let before = funds.free();
        funds.holds.retain(|h| h.0 + SLACK > asked);
        let moved = (funds.free() - before).abs() >= 1.0;
        drop(all);
        if moved { self.db.funds_changed(); } // the screen is only told of a change
    }

    /// The broker's figure if it was read within the last two seconds, or since the account's last turn.
    pub(crate) fn fresh_funds(&self, pool: Pool) -> Option<f64> {
        self.funds.lock().unwrap().get(&pool).filter(|f| f.read_at.elapsed() < FRESH + Duration::from_secs(self.margin_turns.load(Ordering::Relaxed).saturating_sub(1))).map(Funds::free)
    }

    /// Free margin for a preview: from memory when fresh, otherwise asked now.
    pub(crate) async fn funds_for_preview(&self, a: &Account, exchange: &str) -> Result<f64> {
        let pool = (a.id, exchange == "MCX");
        if let Some(free) = self.fresh_funds(pool) { return Ok(free); }
        let asked = Instant::now();
        let available = self.brokers.available_margin(a, exchange).await?;
        self.note_funds(pool, available, asked);
        Ok(available)
    }

    /// Only when the background reads have stopped working does Send wait for the broker.
    pub(crate) async fn refresh_if_stale(&self, a: &Account, pool: Pool) {
        if self.funds.lock().unwrap().get(&pool).is_none_or(|f| f.read_at.elapsed() < STALE) { return; }
        let asked = Instant::now();
        match self.brokers.available_margin(a, if pool.1 { "MCX" } else { "NFO" }).await {
            Ok(available) => self.note_funds(pool, available, asked),
            Err(e) => tracing::warn!("{}: could not read the margin: {e}", a.name),
        }
    }

    /// The part of an account's free margin that new orders may use; the rest is spare against price moves.
    pub(crate) fn usable(&self, free: f64) -> f64 { free * f64::from(self.db.margin_use()) / 100.0 }

    /// The check at Send: no call to the broker. Takes the amount if it is there.
    pub(crate) fn take_margin(&self, pool: Pool, required: f64) -> Result<()> {
        let mut all = self.funds.lock().unwrap();
        // Nothing read yet cannot happen after a preview; if it did, the broker still checks.
        let Some(funds) = all.get_mut(&pool) else { return Ok(()) };
        let (free, percent) = (funds.free(), self.db.margin_use());
        let usable = free * f64::from(percent) / 100.0;
        if required > usable { bail!("not enough margin (needs {required:.0}, may use {usable:.0}: {percent}% of {free:.0} free)"); }
        funds.holds.push((Instant::now(), required));
        drop(all);
        self.db.funds_changed();
        Ok(())
    }

    /// Free margin of an account (equity pool), for the screen; none until it has been read.
    pub fn margin_free(&self, account_id: i64) -> Option<f64> {
        let all = self.funds.lock().unwrap();
        all.get(&(account_id, false)).or_else(|| all.get(&(account_id, true))).map(Funds::free)
    }

    /// Reads the account's margin in the background, shortly. Never on the way of an order.
    pub fn funds_soon(self: &Arc<Self>, a: Account) { self.funds_after(a, SETTLE); }

    fn funds_after(self: &Arc<Self>, a: Account, wait: Duration) {
        if !a.logged_in() || !self.funds_reading.lock().unwrap().insert(a.id) { return; }
        let engine = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let mut pools: Vec<bool> = engine.funds.lock().unwrap().keys().filter(|p| p.0 == a.id).map(|p| p.1).collect();
            if pools.is_empty() { pools.push(false); }
            for commodity in pools {
                let asked = Instant::now();
                match engine.brokers.available_margin(&a, if commodity { "MCX" } else { "NFO" }).await {
                    Ok(available) => engine.note_funds((a.id, commodity), available, asked),
                    Err(e) => tracing::warn!("{}: could not read the margin: {e}", a.name),
                }
            }
            engine.funds_reading.lock().unwrap().remove(&a.id);
        });
    }

    /// Runs for the life of the server: keeps every account's figure current, well inside the brokers' limits.
    pub async fn keep_funds_current(self: Arc<Self>) {
        let mut tick = tokio::time::interval(EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_idle: Option<Instant> = None;
        let mut second = 0u64;
        loop {
            tick.tick().await;
            let watched = self.screen_seen.lock().unwrap().is_some_and(|at| at.elapsed() < WATCHED_FOR);
            if !watched && last_idle.is_some_and(|at| at.elapsed() < IDLE_EVERY) { continue; }
            if !watched { last_idle = Some(Instant::now()); }
            second += 1;
            match self.db.accounts_shared() {
                Ok(accounts) => {
                    let every = if watched { turns(accounts.iter().filter(|a| a.enabled).count()) } else { 1 };
                    self.margin_turns.store(every, Ordering::Relaxed);
                    // Orders of an account bring a read at once (`funds_soon`), whatever its turn.
                    for a in accounts.iter().filter(|a| a.enabled && (a.id as u64 + second) % every == 0) { self.funds_after(a.clone(), Duration::ZERO); }
                }
                Err(e) => tracing::error!("margin refresh could not read the accounts: {e:#}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::turns;

    #[test]
    fn accounts_take_turns_only_when_there_are_many() {
        assert_eq!([0, 1, 200, 201, 400, 1000, 5000].map(turns), [1, 1, 1, 2, 2, 5, 5]);
    }
}
