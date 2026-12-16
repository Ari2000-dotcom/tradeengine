//! Broker adapters: Zerodha Kite Connect v3, Angel One SmartAPI, and a fake broker for testing.
use crate::{db::{Account, OrderRow}, limits::{Api, Limiter}};
use anyhow::{anyhow, bail, Context, Result};
use reqwest::{Client, Method, Proxy, RequestBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::{BTreeMap, HashMap}, sync::Mutex, time::Duration};

const KITE: &str = "https://api.kite.trade";
const ANGEL: &str = "https://apiconnect.angelone.in";

#[derive(Debug)]
pub enum PlaceError {
    /// The broker clearly refused. No order exists.
    Rejected(String),
    /// Timeout or unreadable reply. The order MAY exist, so it is never re-sent automatically.
    Unknown(String),
}

#[derive(Debug, Clone)]
pub struct BrokerOrder {
    pub order_id: String,
    pub tag: String,
    pub status: String,
    pub filled: i64,
    pub avg_price: f64,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub exchange: String,
    pub symbol: String,
    pub product: String,
    pub quantity: i64,
    /// Figures the broker reports with the position; absent if it sends none.
    pub avg_price: Option<f64>,
    pub ltp: Option<f64>,
    pub pnl: Option<f64>,
    /// Rupees per unit of price and quantity; 1 except where the broker says otherwise (Zerodha commodities).
    pub multiplier: f64,
    /// Filled in from the instrument list when shown.
    pub lot_size: Option<i64>,
}

pub struct Brokers {
    clients: Mutex<HashMap<i64, (String, Client)>>,
    fake: Mutex<Vec<(i64, OrderRow, BrokerOrder)>>,
    pub live: bool,
    pub ip_check_url: String,
    pub server_mac: String,
    pub limits: Limiter,
}

fn num(v: &Value) -> f64 {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(0.0)
}
fn maybe(v: &Value) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}
fn text(v: &Value) -> String {
    v.as_str().map(str::to_owned).unwrap_or_else(|| if v.is_null() { String::new() } else { v.to_string() })
}
fn angel_product(p: &str) -> &'static str {
    match p { "CNC" => "DELIVERY", "NRML" => "CARRYFORWARD", _ => "INTRADAY" }
}
fn kite_product(angel: &str) -> String {
    match angel { "DELIVERY" => "CNC", "CARRYFORWARD" => "NRML", "INTRADAY" => "MIS", other => other }.to_string()
}

impl Brokers {
    pub fn new(live: bool, ip_check_url: String, server_mac: String) -> Self {
        Self { clients: Default::default(), fake: Default::default(), live, ip_check_url, server_mac, limits: Default::default() }
    }

    /// One long-lived HTTP client per account, locked to that account's proxy.
    /// There is deliberately no direct-connection fallback: if the proxy is down the request fails.
    fn client(&self, a: &Account) -> Result<Client> {
        let mut cache = self.clients.lock().unwrap();
        if let Some((proxy, c)) = cache.get(&a.id) {
            if proxy == &a.proxy_url {
                return Ok(c.clone());
            }
        }
        if a.proxy_url.is_empty() {
            bail!("no proxy configured; refusing to use the server's own IP");
        }
        let c = Client::builder()
            .proxy(Proxy::all(&a.proxy_url).context("invalid proxy URL")?)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(7))
            .pool_idle_timeout(Duration::from_secs(300))
            .tcp_nodelay(true)
            .build()?;
        cache.insert(a.id, (a.proxy_url.clone(), c.clone()));
        Ok(c)
    }

    /// Confirms the proxy really exits from the IP registered with the broker.
    pub async fn verify_ip(&self, a: &Account) -> Result<()> {
        if a.broker == "fake" {
            return Ok(());
        }
        let seen = self.client(a)?.get(&self.ip_check_url).send().await
            .context("proxy check failed")?.error_for_status()?.text().await?;
        if seen.trim() != a.static_ip {
            bail!("proxy exits from {} but the registered static IP is {}", seen.trim(), a.static_ip);
        }
        Ok(())
    }

    fn kite(&self, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        Ok(self.client(a)?.request(method, format!("{KITE}{path}"))
            .header("X-Kite-Version", "3")
            .header("Authorization", format!("token {}:{}", a.creds.api_key, a.session)))
    }

    fn angel(&self, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        let mut req = self.client(a)?.request(method, format!("{ANGEL}{path}"))
            .header("Content-Type", "application/json").header("Accept", "application/json")
            .header("X-UserType", "USER").header("X-SourceID", "WEB")
            .header("X-ClientLocalIP", "127.0.0.1").header("X-ClientPublicIP", &a.static_ip)
            .header("X-MACAddress", &self.server_mac).header("X-PrivateKey", &a.creds.api_key);
        if !a.session.is_empty() {
            req = req.bearer_auth(&a.session);
        }
        Ok(req)
    }

    /// Zerodha: `code` is the request_token. Angel One: `code` is the current TOTP.
    pub async fn login(&self, a: &Account, code: &str) -> Result<String> {
        self.verify_ip(a).await?;
        self.limits.acquire(&a.broker, a.id, Api::Login).await?;
        match a.broker.as_str() {
            "fake" => Ok("fake-session".into()),
            "zerodha" => {
                let checksum = hex::encode(Sha256::digest(format!("{}{}{}", a.creds.api_key, code, a.creds.api_secret)));
                let req = self.client(a)?.post(format!("{KITE}/session/token")).header("X-Kite-Version", "3")
                    .form(&[("api_key", a.creds.api_key.as_str()), ("request_token", code), ("checksum", &checksum)]);
                let data = reply(req).await.map_err(describe)?;
                if text(&data["user_id"]) != a.client_id {
                    bail!("logged in as {} but this account is {}", text(&data["user_id"]), a.client_id);
                }
                Ok(text(&data["access_token"]))
            }
            "angel" => {
                if self.server_mac.is_empty() {
                    bail!("set SERVER_MAC before using Angel One");
                }
                let mut fresh = a.clone();
                fresh.session.clear();
                let req = self.angel(&fresh, Method::POST, "/rest/auth/angelbroking/user/v1/loginByPassword")?
                    .json(&json!({"clientcode": a.client_id, "password": a.creds.pin, "totp": code}));
                let data = reply(req).await.map_err(describe)?;
                Ok(text(&data["jwtToken"]))
            }
            other => bail!("unknown broker {other}"),
        }
    }

    pub async fn available_margin(&self, a: &Account, exchange: &str) -> Result<f64> {
        self.limits.acquire(&a.broker, a.id, Api::Funds).await?;
        match a.broker.as_str() {
            "fake" => Ok(a.creds.fake_funds),
            "zerodha" => {
                let segment = if exchange == "MCX" { "commodity" } else { "equity" };
                let d = reply(self.kite(a, Method::GET, &format!("/user/margins/{segment}"))?).await.map_err(describe)?;
                Ok(num(&d["net"]))
            }
            _ => {
                let d = reply(self.angel(a, Method::GET, "/rest/secure/angelbroking/user/v1/getRMS")?).await.map_err(describe)?;
                Ok(num(&d["net"]))
            }
        }
    }

    /// Margin the broker says this order needs.
    pub async fn required_margin(&self, a: &Account, o: &OrderRow) -> Result<f64> {
        self.limits.acquire(&a.broker, a.id, Api::Margin).await?;
        let required = match a.broker.as_str() {
            "fake" => o.price * o.quantity as f64,
            "zerodha" => {
                let body = json!([{"exchange": o.exchange, "tradingsymbol": o.symbol, "transaction_type": o.side,
                    "variety": "regular", "product": o.product, "order_type": o.order_type,
                    "quantity": o.quantity, "price": o.price, "trigger_price": o.trigger_price}]);
                let d = reply(self.kite(a, Method::POST, "/margins/orders")?.json(&body)).await.map_err(describe)?;
                num(&d[0]["total"])
            }
            _ => {
                let body = json!({"positions": [{"exchange": o.exchange, "qty": o.quantity, "price": o.price,
                    "productType": angel_product(&o.product), "token": o.token, "tradeType": o.side,
                    "orderType": if o.order_type == "SL" { "STOPLOSS_LIMIT" } else { "LIMIT" }}]});
                let d = reply(self.angel(a, Method::POST, "/rest/secure/angelbroking/margin/v1/batch")?.json(&body))
                    .await.map_err(describe)?;
                num(&d["totalMarginRequired"])
            }
        };
        if required <= 0.0 {
            bail!("broker returned no margin figure");
        }
        Ok(required)
    }

    /// Margin for all legs together, including the hedge benefit the broker gives.
    pub async fn basket_margin(&self, a: &Account, orders: &[OrderRow]) -> Result<f64> {
        self.limits.acquire(&a.broker, a.id, Api::Margin).await?;
        let required = match a.broker.as_str() {
            "fake" => orders.iter().map(|o| o.price * o.quantity as f64).sum(),
            "zerodha" => {
                let body: Vec<Value> = orders.iter().map(|o| json!({"exchange": o.exchange, "tradingsymbol": o.symbol,
                    "transaction_type": o.side, "variety": "regular", "product": o.product, "order_type": o.order_type,
                    "quantity": o.quantity, "price": o.price, "trigger_price": o.trigger_price})).collect();
                let d = reply(self.kite(a, Method::POST, "/margins/basket?consider_positions=true")?.json(&body)).await.map_err(describe)?;
                // "initial" is what must be free while the orders are being placed.
                num(&d["initial"]["total"])
            }
            _ => {
                let positions: Vec<Value> = orders.iter().map(|o| json!({"exchange": o.exchange, "qty": o.quantity, "price": o.price,
                    "productType": angel_product(&o.product), "token": o.token, "tradeType": o.side, "orderType": "LIMIT"})).collect();
                let d = reply(self.angel(a, Method::POST, "/rest/secure/angelbroking/margin/v1/batch")?
                    .json(&json!({"positions": positions}))).await.map_err(describe)?;
                num(&d["totalMarginRequired"])
            }
        };
        if required <= 0.0 {
            bail!("broker returned no margin figure");
        }
        Ok(required)
    }

    fn require_live(&self) -> Result<()> {
        if !self.live {
            bail!("live trading is off (set LIVE_TRADING=true)");
        }
        Ok(())
    }

    fn angel_body(o: &OrderRow) -> Value {
        json!({"variety": if o.order_type == "SL" { "STOPLOSS" } else { "NORMAL" },
            "tradingsymbol": o.symbol, "symboltoken": o.token, "exchange": o.exchange, "transactiontype": o.side,
            "ordertype": if o.order_type == "SL" { "STOPLOSS_LIMIT" } else { "LIMIT" },
            "producttype": angel_product(&o.product), "duration": "DAY", "price": o.price.to_string(),
            "triggerprice": o.trigger_price.to_string(), "quantity": o.quantity.to_string(), "ordertag": o.tag})
    }

    /// Returns the broker's order id.
    pub async fn place(&self, a: &Account, o: &OrderRow) -> Result<String, PlaceError> {
        let refuse = |e: anyhow::Error| PlaceError::Rejected(e.to_string());
        if a.broker == "fake" {
            return Ok(self.fake_place(a, o).await);
        }
        self.require_live().map_err(refuse)?;
        let data = if a.broker == "zerodha" {
            let mut form = vec![("tradingsymbol", o.symbol.clone()), ("exchange", o.exchange.clone()),
                ("transaction_type", o.side.clone()), ("order_type", o.order_type.clone()),
                ("quantity", o.quantity.to_string()), ("product", o.product.clone()),
                ("price", o.price.to_string()), ("validity", "DAY".into()), ("tag", o.tag.clone())];
            if o.order_type == "SL" {
                form.push(("trigger_price", o.trigger_price.to_string()));
            }
            reply(self.kite(a, Method::POST, "/orders/regular").map_err(refuse)?.form(&form)).await?
        } else {
            reply(self.angel(a, Method::POST, "/rest/secure/angelbroking/order/v1/placeOrder")
                .map_err(refuse)?.json(&Self::angel_body(o))).await?
        };
        let id = text(if a.broker == "zerodha" { &data["order_id"] } else { &data["orderid"] });
        if id.is_empty() {
            return Err(PlaceError::Unknown("broker reply had no order id".into()));
        }
        Ok(id)
    }

    pub async fn modify(&self, a: &Account, o: &OrderRow) -> Result<()> {
        if a.broker == "fake" {
            return Ok(());
        }
        self.require_live()?;
        if a.broker == "zerodha" {
            let mut form = vec![("order_type", o.order_type.clone()), ("price", o.price.to_string()),
                ("quantity", o.quantity.to_string()), ("validity", "DAY".to_string())];
            if o.order_type == "SL" {
                form.push(("trigger_price", o.trigger_price.to_string()));
            }
            reply(self.kite(a, Method::PUT, &format!("/orders/regular/{}", o.broker_order_id))?.form(&form))
                .await.map_err(describe)?;
        } else {
            let mut body = Self::angel_body(o);
            body["orderid"] = json!(o.broker_order_id);
            reply(self.angel(a, Method::POST, "/rest/secure/angelbroking/order/v1/modifyOrder")?.json(&body))
                .await.map_err(describe)?;
        }
        Ok(())
    }

    pub async fn cancel(&self, a: &Account, o: &OrderRow) -> Result<()> {
        if a.broker == "fake" {
            for (_, _, b) in self.fake.lock().unwrap().iter_mut() {
                if b.order_id == o.broker_order_id && (b.status == "OPEN" || b.status == "TRIGGER PENDING") {
                    b.status = "CANCELLED".into();
                }
            }
            return Ok(());
        }
        self.require_live()?;
        if a.broker == "zerodha" {
            reply(self.kite(a, Method::DELETE, &format!("/orders/regular/{}", o.broker_order_id))?).await.map_err(describe)?;
        } else {
            let body = json!({"variety": if o.order_type == "SL" { "STOPLOSS" } else { "NORMAL" }, "orderid": o.broker_order_id});
            reply(self.angel(a, Method::POST, "/rest/secure/angelbroking/order/v1/cancelOrder")?.json(&body))
                .await.map_err(describe)?;
        }
        Ok(())
    }

    pub async fn order_book(&self, a: &Account) -> Result<Vec<BrokerOrder>> {
        self.limits.acquire(&a.broker, a.id, Api::OrderBook).await?;
        if a.broker == "fake" {
            return Ok(self.fake.lock().unwrap().iter().filter(|x| x.0 == a.id).map(|x| x.2.clone()).collect());
        }
        let zerodha = a.broker == "zerodha";
        let req = if zerodha {
            self.kite(a, Method::GET, "/orders")?
        } else {
            self.angel(a, Method::GET, "/rest/secure/angelbroking/order/v1/getOrderBook")?
        };
        let data = reply(req).await.map_err(describe)?;
        Ok(data.as_array().map(Vec::as_slice).unwrap_or_default().iter().map(|r| BrokerOrder {
            order_id: text(&r[if zerodha { "order_id" } else { "orderid" }]),
            tag: text(&r[if zerodha { "tag" } else { "ordertag" }]),
            status: text(&r["status"]).to_uppercase(),
            filled: num(&r[if zerodha { "filled_quantity" } else { "filledshares" }]) as i64,
            avg_price: num(&r[if zerodha { "average_price" } else { "averageprice" }]),
            message: text(&r[if zerodha { "status_message" } else { "text" }]),
        }).collect())
    }

    pub async fn positions(&self, a: &Account) -> Result<Vec<Position>> {
        self.limits.acquire(&a.broker, a.id, Api::Positions).await?;
        if a.broker == "fake" {
            // Per instrument: (bought, bought value, sold, sold value).
            let mut net: BTreeMap<(String, String, String), (i64, f64, i64, f64)> = BTreeMap::new();
            for (_, o, b) in self.fake.lock().unwrap().iter().filter(|x| x.0 == a.id && x.2.filled > 0) {
                let t = net.entry((o.exchange.clone(), o.symbol.clone(), o.product.clone())).or_default();
                let value = b.filled as f64 * b.avg_price;
                if o.side == "BUY" { t.0 += b.filled; t.1 += value; } else { t.2 += b.filled; t.3 += value; }
            }
            let orders = self.fake.lock().unwrap();
            return Ok(net.into_iter().map(|((exchange, symbol, product), (bought, buy_value, sold, sell_value))| {
                let quantity = bought - sold;
                let avg_price = match quantity.signum() { 1 => Some(buy_value / bought as f64), -1 => Some(sell_value / sold as f64), _ => None };
                // There is no market in test mode, so the price is made up: it swings around the first fill.
                let ltp = orders.iter().find(|x| x.1.symbol == symbol && x.2.filled > 0).map(|x| simulated_price(&symbol, x.2.avg_price));
                let pnl = ltp.zip(avg_price).map(|(ltp, avg)| (ltp - avg) * quantity as f64);
                Position { exchange, symbol, product, quantity, avg_price, ltp, pnl, multiplier: 1.0, lot_size: None }
            }).collect());
        }
        let zerodha = a.broker == "zerodha";
        let req = if zerodha {
            self.kite(a, Method::GET, "/portfolio/positions")?
        } else {
            self.angel(a, Method::GET, "/rest/secure/angelbroking/order/v1/getPosition")?
        };
        let data = reply(req).await.map_err(describe)?;
        let list = if zerodha { &data["net"] } else { &data };
        Ok(list.as_array().map(Vec::as_slice).unwrap_or_default().iter().map(|p| Position {
            exchange: text(&p["exchange"]),
            symbol: text(&p["tradingsymbol"]),
            product: if zerodha { text(&p["product"]) } else { kite_product(&text(&p["producttype"])) },
            quantity: num(&p[if zerodha { "quantity" } else { "netqty" }]) as i64,
            avg_price: maybe(&p[if zerodha { "average_price" } else { "avgnetprice" }]),
            ltp: maybe(&p[if zerodha { "last_price" } else { "ltp" }]),
            pnl: maybe(&p["pnl"]),
            multiplier: maybe(&p["multiplier"]).filter(|m| *m > 0.0).unwrap_or(1.0),
            lot_size: None,
        }).collect())
    }

    /// Simulated exchange: most orders fill, some fill partly, some stay open.
    async fn fake_place(&self, a: &Account, o: &OrderRow) -> String {
        tokio::time::sleep(Duration::from_millis(40 + (a.id as u64 * 7) % 80)).await;
        let filled = match a.id % 10 {
            _ if o.order_type == "SL" => 0,
            0 => 0,
            5 => o.quantity / o.qty_per_lot / 2 * o.qty_per_lot,
            _ => o.quantity,
        };
        let id = format!("F{}", o.tag);
        let status = if o.order_type == "SL" { "TRIGGER PENDING" } else if filled == o.quantity { "COMPLETE" } else { "OPEN" };
        self.fake.lock().unwrap().push((a.id, o.clone(), BrokerOrder {
            order_id: id.clone(), tag: o.tag.clone(), status: status.into(), filled,
            avg_price: if filled > 0 { o.price } else { 0.0 }, message: String::new(),
        }));
        id
    }
}

/// Test mode only: a price within 12% of `around`, the same for every account, moving with the clock.
fn simulated_price(symbol: &str, around: f64) -> f64 {
    let offset: u32 = symbol.bytes().map(u32::from).sum();
    let seconds = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    let price = around * (1.0 + 0.12 * (seconds / 15.0 + offset as f64).sin());
    (price * 20.0).round() / 20.0
}

fn describe(e: PlaceError) -> anyhow::Error {
    match e {
        PlaceError::Rejected(m) | PlaceError::Unknown(m) => anyhow!(m),
    }
}

/// Sends a request and returns the `data` field. Separates a clear refusal from an unknown outcome.
async fn reply(req: RequestBuilder) -> Result<Value, PlaceError> {
    let res = req.send().await.map_err(|e| {
        PlaceError::Unknown(e.without_url().to_string())
    })?;
    let status = res.status();
    let body: Value = res.json().await.map_err(|_| {
        // 403 and 429 are refusals at the door (rate limit or session), so no order was created.
        let msg = format!("unreadable reply (HTTP {status})");
        if status.as_u16() == 403 || status.as_u16() == 429 { PlaceError::Rejected(msg) } else { PlaceError::Unknown(msg) }
    })?;
    let ok = body["status"] == json!("success") || body["status"] == json!(true);
    if ok && status.is_success() {
        return Ok(body["data"].clone());
    }
    let message = text(&body["message"]);
    let message = if message.is_empty() { format!("HTTP {status}") } else { message };
    if status.is_server_error() {
        Err(PlaceError::Unknown(message))
    } else {
        Err(PlaceError::Rejected(message))
    }
}
