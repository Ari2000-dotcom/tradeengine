//! Live prices from Angel One's market data feed (SmartAPI WebSocket Streaming 2.0).
//! One connection serves every client: prices are the same for all, so it uses the first logged-in
//! Angel One client that has a feed token, and subscribes to the contracts of all open positions (price) and of recent basket legs (best five levels).
use crate::{db::Account, engine::Engine};
use anyhow::{anyhow, bail, Context, Result};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use std::{collections::HashSet, sync::{atomic::Ordering, Arc}, time::{Duration, Instant}};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};

const URL: &str = "wss://smartapisocket.angelone.in/smart-stream";
/// The feed allows 1000 subscriptions per connection.
const LIMIT: usize = 1000;

/// The feed's code for an exchange, or None for one it does not carry here.
pub fn exchange_type(exchange: &str) -> Option<u8> {
    match exchange { "NSE" => Some(1), "NFO" => Some(2), "BSE" => Some(3), "BFO" => Some(4), "MCX" => Some(5), _ => None }
}

/// One LTP-mode packet (little endian): mode, exchange type, 25-byte token, sequence, timestamp, LTP in paise.
pub fn parse_tick(b: &[u8]) -> Option<(String, f64)> {
    if b.len() < 47 || b[0] != 1 { return None; }
    let token: String = b[2..27].iter().take_while(|c| **c != 0).map(|c| *c as char).collect();
    let paise = i32::from_le_bytes(b[43..47].try_into().ok()?);
    Some((format!("{}|{}", b[1], token), paise as f64 / 100.0))
}

/// How long a basket contract keeps its depth subscription after it was last asked for.
const DEPTH_KEPT: Duration = Duration::from_secs(1800);

/// The best five buy and sell levels, best first, as (price, quantity).
#[derive(Clone, Debug)]
pub struct Depth { pub bids: Vec<(f64, i64)>, pub asks: Vec<(f64, i64)>, pub at: Instant }

/// A snap-quote packet (mode 3): the last price, then ten 20-byte depth levels from byte 147
/// (side flag, quantity, price in paise, order count).
pub fn parse_depth(b: &[u8]) -> Option<(String, f64, Depth)> {
    if b.len() < 347 || b[0] != 3 { return None; }
    let token: String = b[2..27].iter().take_while(|c| **c != 0).map(|c| *c as char).collect();
    let int = |at: usize| i64::from_le_bytes(b[at..at + 8].try_into().unwrap());
    let mut sides: [Vec<(f64, i64)>; 2] = Default::default();
    for n in 0..10 {
        let at = 147 + n * 20;
        let (quantity, paise) = (int(at + 2), int(at + 10));
        if quantity > 0 && paise > 0 { sides[usize::from(b[at] != 0)].push((paise as f64 / 100.0, quantity)); }
    }
    let [mut bids, mut asks] = sides;
    if bids.is_empty() || asks.is_empty() { return None; }
    // Which flag means "buy" is not trusted: the best bid is always below the best ask.
    if bids[0].0 > asks[0].0 { std::mem::swap(&mut bids, &mut asks); }
    bids.sort_by(|a, b| b.0.total_cmp(&a.0));
    asks.sort_by(|a, b| a.0.total_cmp(&b.0));
    Some((format!("{}|{}", b[1], token), int(43) as f64 / 100.0, Depth { bids, asks, at: Instant::now() }))
}

fn wanted_depth(engine: &Engine) -> HashSet<(u8, String)> {
    let mut asked = engine.watching.lock().unwrap();
    asked.retain(|_, at| at.elapsed() < DEPTH_KEPT);
    asked.keys().take(LIMIT / 4).cloned().collect()
}

fn wanted(engine: &Engine) -> HashSet<(u8, String)> {
    let holdings = engine.holdings.lock().unwrap();
    holdings.values().flat_map(|h| &h.positions)
        .filter(|p| !p.token.is_empty())
        .filter_map(|p| exchange_type(&p.exchange).map(|t| (t, p.token.clone())))
        .take(LIMIT).collect()
}

async fn run(engine: &Engine, a: &Account, bearer: bool) -> Result<()> {
    let mut request = URL.into_client_request()?;
    let h = request.headers_mut();
    let auth = if bearer { format!("Bearer {}", a.jwt()) } else { a.jwt().to_string() };
    h.insert("Authorization", HeaderValue::from_str(&auth)?);
    h.insert("x-api-key", HeaderValue::from_str(&a.creds.api_key)?);
    h.insert("x-client-code", HeaderValue::from_str(&a.client_id)?);
    h.insert("x-feed-token", HeaderValue::from_str(a.feed_token())?);
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(10), tokio_tungstenite::connect_async(request))
        .await.context("price feed connect timed out")??;
    tracing::info!("{}: live prices connected", a.name);
    engine.prices_live.store(true, Ordering::Relaxed);
    engine.db.positions_changed();

    let mut subscribed: HashSet<(u8, String)> = HashSet::new();
    let (mut ping, mut look, mut flush) = (tokio::time::interval(Duration::from_secs(25)), tokio::time::interval(Duration::from_millis(100)),
        tokio::time::interval(Duration::from_millis(500)));
    let mut deep: HashSet<(u8, String)> = HashSet::new();
    let (mut dirty, mut heard, mut ticked) = (false, tokio::time::Instant::now(), false);
    loop {
        tokio::select! {
            message = socket.next() => {
                heard = tokio::time::Instant::now();
                match message.ok_or_else(|| anyhow!("price feed closed"))?? {
                    Message::Binary(b) => if let Some((key, price, depth)) = parse_depth(&b) {
                        engine.depth.lock().unwrap().insert(key.clone(), depth);
                        engine.ticked.lock().unwrap().insert(key.clone());
                        engine.ticked.lock().unwrap().insert(key.clone());
                        engine.ltp.lock().unwrap().insert(key, price);
                        engine.priced.notify_one();
                        dirty = true;
                    } else if let Some((key, price)) = parse_tick(&b) {
                        if !ticked { ticked = true; tracing::info!("price feed: first price received ({key} = {price}), {} contracts subscribed", subscribed.len()); }
                        engine.ltp.lock().unwrap().insert(key, price);
                        dirty = true;
                    },
                    Message::Text(t) if t.as_str() != "pong" => tracing::warn!("price feed: {t}"),
                    _ => {}
                }
            }
            _ = look.tick() => {
                let asked = wanted_depth(engine);
                let fresh: Vec<&(u8, String)> = asked.iter().filter(|k| !deep.contains(*k)).collect();
                if !fresh.is_empty() {
                    let mut by_exchange: std::collections::BTreeMap<u8, Vec<&str>> = Default::default();
                    for (t, token) in &fresh { by_exchange.entry(*t).or_default().push(token); }
                    let list: Vec<_> = by_exchange.iter().map(|(t, tokens)| json!({"exchangeType": t, "tokens": tokens})).collect();
                    let request = json!({"correlationID": "depth0001", "action": 1, "params": {"mode": 3, "tokenList": list}});
                    socket.send(Message::text(request.to_string())).await?;
                    deep.extend(fresh.into_iter().cloned());
                }
                let now = wanted(engine);
                let fresh: Vec<&(u8, String)> = now.iter().filter(|k| !subscribed.contains(*k)).collect();
                if !fresh.is_empty() {
                    let mut by_exchange: std::collections::BTreeMap<u8, Vec<&str>> = Default::default();
                    for (t, token) in &fresh { by_exchange.entry(*t).or_default().push(token); }
                    let list: Vec<_> = by_exchange.iter().map(|(t, tokens)| json!({"exchangeType": t, "tokens": tokens})).collect();
                    let request = json!({"correlationID": "prices001", "action": 1, "params": {"mode": 1, "tokenList": list}});
                    socket.send(Message::text(request.to_string())).await?;
                    subscribed.extend(fresh.into_iter().cloned());
                }
            }
            _ = flush.tick() => {
                if dirty { dirty = false; engine.db.positions_changed(); } // prices reach the screen twice a second at most; orders and stop-losses do not wait for this
            }
            _ = ping.tick() => {
                if heard.elapsed() > Duration::from_secs(90) { bail!("price feed went silent"); }
                socket.send(Message::text("ping")).await?;
            }
        }
    }
}

/// Keeps the price feed connected whenever an Angel One client with a feed token is logged in.
pub async fn supervise(engine: Arc<Engine>) {
    let mut bearer = false;
    loop {
        let account = engine.db.accounts().unwrap_or_default().into_iter()
            .find(|a| a.broker == "angel" && a.logged_in() && !a.feed_token().is_empty());
        match account {
            None => tokio::time::sleep(Duration::from_secs(3)).await,
            Some(a) => {
                let result = run(&engine, &a, bearer).await;
                engine.prices_live.store(false, Ordering::Relaxed);
                engine.depth.lock().unwrap().clear(); // prices from before the break must not be acted on
                engine.ltp.lock().unwrap().clear(); // nor shown as current
                engine.db.positions_changed();
                if let Err(e) = result {
                    tracing::warn!("live prices stopped, using polled prices: {e}");
                    bearer = !bearer; // some tokens are accepted only with the "Bearer " prefix, so try both
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_an_ltp_packet() {
        // Layout from Angel One's docs: mode, exchange type, 25-byte token, sequence, timestamp, LTP (paise), little endian.
        let mut b = vec![0u8; 51];
        b[0] = 1; b[1] = 4;
        b[2..7].copy_from_slice(b"61234");
        b[43..47].copy_from_slice(&1234_i32.to_le_bytes());
        assert_eq!(parse_tick(&b), Some(("4|61234".to_string(), 12.34)));
        assert_eq!(parse_tick(&b[..40]), None);
        b[0] = 2;
        assert_eq!(parse_tick(&b), None, "only LTP mode is subscribed");
    }

    #[test]
    fn reads_depth_whichever_way_the_flags_are() {
        for buy_flag in [0u8, 1] {
            let mut b = vec![0u8; 379];
            b[0] = 3; b[1] = 2;
            b[2..7].copy_from_slice(b"52816");
            b[43..51].copy_from_slice(&1000_i64.to_le_bytes());
            for (n, (flag, quantity, paise)) in [(buy_flag, 65i64, 995i64), (buy_flag, 130, 990), (1 - buy_flag, 200, 1005)].into_iter().enumerate() {
                let at = 147 + n * 20;
                b[at] = flag;
                b[at + 2..at + 10].copy_from_slice(&quantity.to_le_bytes());
                b[at + 10..at + 18].copy_from_slice(&paise.to_le_bytes());
            }
            let (key, ltp, depth) = parse_depth(&b).unwrap();
            assert_eq!((key.as_str(), ltp), ("2|52816", 10.0));
            assert_eq!(depth.bids, vec![(9.95, 65), (9.9, 130)]);
            assert_eq!(depth.asks, vec![(10.05, 200)]);
        }
    }

    #[test]
    fn exchange_codes() {
        assert_eq!(exchange_type("BFO"), Some(4));
        assert_eq!(exchange_type("NFO"), Some(2));
        assert_eq!(exchange_type("CDS"), None);
    }
}
