//! Live order updates from each broker over WebSocket, tunnelled through that client's proxy.
//! Polling stays on as a backup, so a dropped stream only costs speed.
//! Zerodha: https://kite.trade/docs/connect/v3/websocket/
//! Angel One: https://smartapi.angelbroking.com/docs/WebSocketOrderStatus
use crate::{broker::BrokerOrder, db::Account, engine::Engine};
use anyhow::{anyhow, bail, Context, Result};
use base64::Engine as _;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream, task::JoinHandle};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};

/// Opens a TCP tunnel to host:443 through the client's proxy. Never connects directly.
async fn tunnel(proxy: &str, host: &str) -> Result<TcpStream> {
    let url = reqwest::Url::parse(proxy).context("invalid proxy URL")?;
    let server = (url.host_str().context("proxy has no host")?, url.port_or_known_default().unwrap_or(1080));
    let password = url.password().unwrap_or("");
    match url.scheme() {
        "socks5" | "socks5h" => {
            let stream = if url.username().is_empty() {
                tokio_socks::tcp::Socks5Stream::connect(server, (host, 443)).await?
            } else {
                tokio_socks::tcp::Socks5Stream::connect_with_password(server, (host, 443), url.username(), password).await?
            };
            Ok(stream.into_inner())
        }
        "http" => {
            let mut tcp = TcpStream::connect(server).await?;
            let mut request = format!("CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n");
            if !url.username().is_empty() {
                let auth = base64::engine::general_purpose::STANDARD.encode(format!("{}:{password}", url.username()));
                request += &format!("Proxy-Authorization: Basic {auth}\r\n");
            }
            tcp.write_all((request + "\r\n").as_bytes()).await?;
            // Read byte by byte so no TLS data is swallowed with the proxy's reply.
            let mut reply = Vec::new();
            while !reply.ends_with(b"\r\n\r\n") {
                if reply.len() > 8192 { bail!("proxy reply too long"); }
                reply.push(tcp.read_u8().await?);
            }
            if !reply.split(|&b| b == b' ').nth(1).is_some_and(|code| code == b"200") { bail!("proxy refused the tunnel"); }
            Ok(tcp)
        }
        other => bail!("live updates need an http or socks5 proxy, not {other}; using polling"),
    }
}

fn text(v: &Value) -> String {
    v.as_str().map(str::to_owned).unwrap_or_else(|| if v.is_null() { String::new() } else { v.to_string() })
}
fn num(v: &Value) -> f64 {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(0.0)
}

/// Turns one stream message into an order update, or None for anything else.
pub fn parse(broker: &str, message: &str) -> Option<BrokerOrder> {
    let v: Value = serde_json::from_str(message).ok()?;
    let zerodha = broker == "zerodha";
    if zerodha && v["type"] != "order" { return None; }
    let o = if zerodha { &v["data"] } else { &v["orderData"] };
    let order = BrokerOrder {
        order_id: text(&o[if zerodha { "order_id" } else { "orderid" }]),
        tag: text(&o[if zerodha { "tag" } else { "ordertag" }]),
        status: text(&o["status"]).to_uppercase(),
        filled: num(&o[if zerodha { "filled_quantity" } else { "filledshares" }]) as i64,
        avg_price: num(&o[if zerodha { "average_price" } else { "averageprice" }]),
        message: text(&o[if zerodha { "status_message" } else { "text" }]),
    };
    (!order.order_id.is_empty() && !order.status.is_empty()).then_some(order)
}

async fn run(engine: &Arc<Engine>, a: &Account) -> Result<()> {
    let (host, url) = if a.broker == "zerodha" {
        let url = reqwest::Url::parse_with_params("wss://ws.kite.trade/", [("api_key", &a.creds.api_key), ("access_token", &a.session)])?;
        ("ws.kite.trade", url.to_string())
    } else {
        ("tns.angelone.in", "wss://tns.angelone.in/smart-order-update".to_string())
    };
    let mut request = url.into_client_request()?;
    if a.broker == "angel" {
        request.headers_mut().insert("Authorization", HeaderValue::from_str(&format!("Bearer {}", a.jwt()))?);
    }
    let connect = async {
        // Order updates are read-only, so a client with no proxy connects straight from this computer.
        if a.proxy_url.is_empty() {
            return anyhow::Ok(tokio_tungstenite::connect_async(request).await?.0);
        }
        let tcp = tunnel(&a.proxy_url, host).await?;
        tcp.set_nodelay(true)?;
        // Certificates are verified (the default).
        anyhow::Ok(tokio_tungstenite::client_async_tls(request, tcp).await?.0)
    };
    let mut socket = tokio::time::timeout(Duration::from_secs(10), connect).await.context("stream connect timed out")??;
    tracing::info!("{}: live order updates connected", a.name);
    engine.order_streams.lock().unwrap().insert(a.id);
    engine.db.positions_changed();
    engine.db.books_changed();
    let mut ping = tokio::time::interval(Duration::from_secs(10));
    let mut heard = tokio::time::Instant::now();
    loop {
        tokio::select! {
            message = socket.next() => {
                let message = message.ok_or_else(|| anyhow!("stream closed"))??;
                heard = tokio::time::Instant::now();
                if let Message::Text(t) = message {
                    if let Some(update) = parse(&a.broker, &t) {
                        engine.apply_update(a.id, &update)?;
                        // Any order of this client moved, whoever placed it: reload the books and the positions now.
                        engine.db.books_changed();
                        let _ = engine.refresh_positions();
                    }
                }
            }
            _ = ping.tick() => {
                if heard.elapsed() > Duration::from_secs(30) { bail!("stream went silent"); }
                // Angel One expects a text "ping"; Zerodha answers a normal ping frame.
                let beat = if a.broker == "angel" { Message::text("ping") } else { Message::Ping(Default::default()) };
                socket.send(beat).await?;
            }
        }
    }
}

/// Keeps one stream per logged-in real account, and replaces it after a new login.
pub async fn supervise(engine: Arc<Engine>) {
    let mut running: HashMap<i64, (String, JoinHandle<()>)> = HashMap::new();
    loop {
        let accounts = engine.db.accounts().unwrap_or_default();
        let wanted: Vec<Account> = accounts.into_iter().filter(|a| a.broker != "fake" && a.logged_in()).collect();
        running.retain(|id, (session, task)| {
            let keep = wanted.iter().any(|a| a.id == *id && &a.session == session);
            if !keep { task.abort(); }
            keep
        });
        for a in wanted {
            if running.get(&a.id).is_some_and(|(_, task)| !task.is_finished()) { continue; }
            let engine = engine.clone();
            let session = a.session.clone();
            running.insert(a.id, (session, tokio::spawn(async move {
                let result = run(&engine, &a).await;
                engine.order_streams.lock().unwrap().remove(&a.id);
                engine.db.positions_changed();
                engine.db.books_changed();
                if let Err(e) = result { tracing::warn!("{}: live updates stopped, polling instead: {e}", a.name); }
                tokio::time::sleep(Duration::from_secs(5)).await; // back off before the supervisor retries
            })));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_both_brokers_messages() {
        let z = parse("zerodha", r#"{"type":"order","data":{"order_id":"1","tag":"t1","status":"COMPLETE","filled_quantity":65,"average_price":101.5}}"#).unwrap();
        assert_eq!((z.status.as_str(), z.filled, z.avg_price), ("COMPLETE", 65, 101.5));
        let a = parse("angel", r#"{"order-status":"AB05","orderData":{"orderid":"2","ordertag":"t2","status":"complete","filledshares":"130","averageprice":99}}"#).unwrap();
        assert_eq!((a.status.as_str(), a.filled, a.tag.as_str()), ("COMPLETE", 130, "t2"));
        assert!(parse("zerodha", r#"{"type":"message","data":"hi"}"#).is_none());
        assert!(parse("angel", r#"{"order-status":"AB00","orderData":{"orderid":"","status":""}}"#).is_none());
        assert!(parse("angel", "pong").is_none());
    }
}
