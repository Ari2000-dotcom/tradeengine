//! Per-client API rate limits, kept a little under each broker's published figure.
//! Angel One: https://smartapi.angelbroking.com/docs/RateLimit (counted per client code)
//! Zerodha:   https://kite.trade/docs/connect/v3/exceptions/
//! Counts are held in memory, so a restart forgets what was already used.
use anyhow::{bail, Result};
use std::{collections::{HashMap, VecDeque}, sync::Mutex, time::{Duration, Instant}};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Api {
    /// Place, modify and cancel share one budget.
    Order,
    OrderBook,
    Positions,
    Funds,
    TradeBook,
    Margin,
    Login,
}

/// Waiting longer than this is refused: the user must know the order did not go.
const MAX_WAIT: Duration = Duration::from_secs(65);
/// Order requests of the hourly and daily quotas that only stop-losses, cancels and closes may use.
const RESERVE: usize = 100;

/// (max requests, window in milliseconds)
fn windows(broker: &str, api: Api) -> &'static [(usize, u64)] {
    match (broker, api) {
        ("angel", Api::Order) => &[(8, 1_050), (480, 61_000), (950, 3_601_000)],
        ("angel", Api::OrderBook | Api::TradeBook | Api::Positions | Api::Login) => &[(1, 1_100)],
        ("angel", Api::Funds) => &[(2, 1_100)],
        ("angel", Api::Margin) => &[(8, 1_050), (480, 61_000), (4_800, 3_601_000)],
        ("zerodha", Api::Order) => &[(8, 1_050), (380, 61_000), (4_800, 86_400_000)],
        ("zerodha", _) => &[(8, 1_050)],
        ("fake", Api::Order) => &[(8, 1_050)],
        _ => &[],
    }
}

#[derive(Default)]
pub struct Limiter {
    used: Mutex<HashMap<(i64, Api), VecDeque<Instant>>>,
    /// Stop-losses waiting for an order slot, per account. They go before anything else.
    urgent: Mutex<HashMap<i64, usize>>,
}

impl Limiter {
    /// Takes a slot if one is free, otherwise says how long to wait.
    #[cfg(test)]
    fn try_take(&self, broker: &str, account: i64, api: Api) -> Option<Duration> { self.try_slot(broker, account, api, false) }

    fn try_slot(&self, broker: &str, account: i64, api: Api, urgent: bool) -> Option<Duration> {
        let rules = windows(broker, api);
        let longest = rules.iter().map(|r| r.1).max()?;
        let mut all = self.used.lock().unwrap();
        let q = all.entry((account, api)).or_default();
        let now = Instant::now();
        while q.front().is_some_and(|t| now.duration_since(*t) >= Duration::from_millis(longest)) { q.pop_front(); }
        let wait = rules.iter().filter_map(|&(max, ms)| {
            let max = if !urgent && api == Api::Order && ms >= 3_600_000 { max.saturating_sub(RESERVE) } else { max };
            // The slot frees when the max-th most recent request leaves the window.
            let oldest = *q.get(q.len().checked_sub(max)?)?;
            Duration::from_millis(ms).checked_sub(now.duration_since(oldest)).filter(|d| !d.is_zero())
        }).max();
        if wait.is_none() { q.push_back(now); }
        wait
    }

    /// Order slot for a stop-loss: jumps ahead of queued new orders.
    pub async fn acquire_urgent(&self, broker: &str, account: i64) -> Result<()> {
        *self.urgent.lock().unwrap().entry(account).or_default() += 1;
        let _waiting = Waiting(self, account);
        self.wait_for(broker, account, Api::Order, true).await
    }

    pub async fn acquire(&self, broker: &str, account: i64, api: Api) -> Result<()> {
        while api == Api::Order && self.urgent.lock().unwrap().get(&account).is_some_and(|&n| n > 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.wait_for(broker, account, api, false).await
    }

    async fn wait_for(&self, broker: &str, account: i64, api: Api, urgent: bool) -> Result<()> {
        while let Some(wait) = self.try_slot(broker, account, api, urgent) {
            if wait > MAX_WAIT {
                bail!("{broker} {api:?} limit reached; free again in {} minutes", wait.as_secs() / 60 + 1);
            }
            tokio::time::sleep(wait).await;
        }
        Ok(())
    }

    /// Order requests left in the hourly or daily quota.
    pub fn orders_left(&self, broker: &str, account: i64) -> usize {
        let all = self.used.lock().unwrap();
        let q = all.get(&(account, Api::Order));
        windows(broker, Api::Order).iter().filter(|r| r.1 >= 3_600_000).map(|&(max, ms)| {
            let used = q.map_or(0, |q| q.iter().filter(|t| t.elapsed() < Duration::from_millis(ms)).count());
            max.saturating_sub(used + RESERVE)
        }).min().unwrap_or(usize::MAX)
    }
}

struct Waiting<'a>(&'a Limiter, i64);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(n) = self.0.urgent.lock().unwrap().get_mut(&self.1) { *n -= 1; }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn take(l: &Limiter, broker: &str, api: Api, n: usize) -> usize {
        (0..n).filter(|_| l.try_take(broker, 1, api).is_none()).count()
    }

    #[test]
    fn keeps_under_published_limits() {
        let l = Limiter::default();
        assert_eq!(take(&l, "angel", Api::Order, 20), 8);
        assert_eq!(take(&l, "angel", Api::OrderBook, 5), 1);
        assert_eq!(take(&l, "angel", Api::Funds, 5), 2);
        assert_eq!(l.orders_left("angel", 1), 842);
        assert_eq!(l.orders_left("zerodha", 2), 4_700); // 100 of the day are kept for protection
    }

    #[tokio::test]
    async fn the_last_of_the_hourly_quota_is_kept_for_stop_losses() {
        let l = Limiter::default();
        l.used.lock().unwrap().insert((1, Api::Order), std::iter::repeat_n(Instant::now() - Duration::from_secs(120), 850).collect());
        assert!(l.acquire("angel", 1, Api::Order).await.is_err(), "a new order may not take it");
        assert!(l.acquire_urgent("angel", 1).await.is_ok(), "a stop-loss may");
    }

    #[tokio::test]
    async fn a_full_hourly_quota_is_refused_not_silently_delayed() {
        let l = Limiter::default();
        l.used.lock().unwrap().insert((1, Api::Order), std::iter::repeat_n(Instant::now(), 950).collect());
        assert!(l.acquire("angel", 1, Api::Order).await.unwrap_err().to_string().contains("limit reached"));
        assert_eq!(l.orders_left("angel", 1), 0);
    }
}
