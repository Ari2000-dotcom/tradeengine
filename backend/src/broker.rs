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

#[derive(Debug, Clone, Default)]
pub struct BrokerOrder {
    pub order_id: String,
    pub tag: String,
    pub status: String,
    pub filled: i64,
    pub avg_price: f64,
    pub message: String,
    pub exchange: String,
    pub symbol: String,
    /// MIS / NRML / CNC.
    pub product: String,
    pub side: String,
    pub order_type: String,
    pub quantity: i64,
    pub price: f64,
    pub trigger: f64,
    /// The broker's own time for this state.
    pub time: String,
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
    /// The broker's id for the contract; Angel One's live price feed needs it.
    #[serde(default)]
    pub token: String,
    /// Filled in from the instrument list when shown.
    pub lot_size: Option<i64>,
}

/// One line of the broker's own order book or trade book, the same shape for both brokers.
#[derive(Clone, Debug, serde::Serialize)]
pub struct BookRow {
    pub time: String, pub symbol: String, pub exchange: String, pub product: String, pub side: String, pub order_type: String,
    pub quantity: i64, pub filled: i64, pub price: f64, pub avg_price: f64, pub status: String,
    pub order_id: String, pub trade_id: String, pub message: String,
    /// Stop trigger price, 0 if none.
    pub trigger: f64,
    /// Our tag, if the order carries one.
    pub tag: String,
}

/// How long a proxy's address, once checked, is trusted. The broker refuses a wrong one anyway.
const IP_GOOD_FOR: Duration = Duration::from_secs(300);

pub struct Brokers {
    clients: Mutex<HashMap<i64, (String, Client)>>,
    fake: Mutex<Vec<(i64, OrderRow, BrokerOrder)>>,
    live: std::sync::atomic::AtomicBool,
    /// Sessions a broker has turned away, waiting to be marked as logged out.
    ended: Mutex<Vec<(i64, String)>>,
    pub ip_check_url: String,
    pub server_mac: String,
    pub limits: Limiter,
    /// For clients with no proxy: one plain client for login and read-only calls, and this computer's public IP.
    direct: std::sync::OnceLock<Client>,
    own_ip: Mutex<String>,
    /// Proxies recently seen going out on the right address, by account: (proxy, when).
    checked: Mutex<HashMap<i64, (String, std::time::Instant)>>,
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
/// One word for each state that ends an order, whatever longer wording the broker uses for it
/// (Angel One: "cancelled after market order"). Everything else is passed on as it is.
pub(crate) fn plain_status(status: &str) -> String {
    let status = status.trim().to_uppercase();
    for done in ["CANCELLED", "REJECTED", "COMPLETE"] {
        if status.starts_with(done) { return done.into(); }
    }
    status
}

fn angel_product(p: &str) -> &'static str {
    match p { "CNC" => "DELIVERY", "NRML" => "CARRYFORWARD", _ => "INTRADAY" }
}
pub(crate) fn kite_product(angel: &str) -> String {
    match angel { "DELIVERY" => "CNC", "CARRYFORWARD" => "NRML", "INTRADAY" => "MIS", other => other }.to_string()
}

impl Brokers {
    pub fn new(live: bool, ip_check_url: String, server_mac: String) -> Self {
        // Angel One's login asks for this computer's MAC address. Use the one in .env, or read it from the network card.
        let server_mac = if server_mac.trim().is_empty() {
            mac_address::get_mac_address().ok().flatten().map(|m| m.to_string()).unwrap_or_default()
        } else { server_mac };
        Self { clients: Default::default(), fake: Default::default(), live: live.into(), ended: Default::default(), ip_check_url, server_mac, limits: Default::default(), direct: Default::default(), own_ip: Default::default(), checked: Default::default() }
    }

    /// The connection an account trades through. With a proxy, always that proxy: if it is down the request fails,
    /// there is deliberately no falling back. With no proxy, straight from this server, and only while this
    /// server's public IP is the account's static IP.
    fn client(&self, a: &Account) -> Result<Client> {
        if a.proxy_url.is_empty() {
            let own = self.own_ip();
            if a.static_ip.is_empty() || a.static_ip != own {
                let here = if own.is_empty() { "not known yet".to_string() } else { own };
                bail!("proxy required: the static IP is '{}' but this server's IP is {here}", a.static_ip);
            }
            return self.direct_client();
        }
        let mut cache = self.clients.lock().unwrap();
        if let Some((proxy, c)) = cache.get(&a.id) {
            if proxy == &a.proxy_url {
                return Ok(c.clone());
            }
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
        if a.proxy_url.is_empty() {
            // The server's own address is kept up to date in the background; ask only if it does not match.
            if self.client(a).is_err() { self.detect_own_ip().await?; }
            self.client(a)?;
            return Ok(());
        }
        let key = format!("{}|{}", a.proxy_url, a.static_ip);
        if self.checked.lock().unwrap().get(&a.id).is_some_and(|(k, at)| *k == key && at.elapsed() < IP_GOOD_FOR) { return Ok(()); }
        let seen = self.client(a)?.get(&self.ip_check_url).send().await
            .context("proxy check failed")?.error_for_status()?.text().await?;
        if seen.trim() != a.static_ip {
            bail!("proxy exits from {} but the registered static IP is {}", seen.trim(), a.static_ip);
        }
        self.checked.lock().unwrap().insert(a.id, (key, std::time::Instant::now()));
        Ok(())
    }

    pub fn own_ip(&self) -> String { self.own_ip.lock().unwrap().clone() }

    /// Asks which public IP this server goes out on. A failed or odd answer keeps the last known one.
    pub async fn detect_own_ip(&self) -> Result<String> {
        let seen = self.direct_client()?.get(&self.ip_check_url).send().await
            .context("could not check this server's IP")?.error_for_status()?.text().await?;
        let ip: std::net::IpAddr = seen.trim().parse().context("the IP check did not return an address")?;
        *self.own_ip.lock().unwrap() = ip.to_string();
        Ok(ip.to_string())
    }

    /// The plain client with no proxy. It trades only for an account whose static IP is this server's (see `client`);
    /// otherwise only login and read-only calls may use it.
    fn direct_client(&self) -> Result<Client> {
        if let Some(c) = self.direct.get() { return Ok(c.clone()); }
        // IPv4 only, so that the address the IP check sees is the one the broker sees.
        let c = Client::builder().redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(5))
            .local_address(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED))
            .timeout(Duration::from_secs(10)).pool_idle_timeout(Duration::from_secs(300)).tcp_nodelay(true).build()?;
        Ok(self.direct.get_or_init(|| c).clone())
    }

    /// Read-only calls go through the client's proxy when it has one, else straight from this computer.
    fn read_client(&self, a: &Account) -> Result<Client> {
        if a.proxy_url.is_empty() { self.direct_client() } else { self.client(a) }
    }

    fn kite(&self, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        self.kite_via(self.client(a)?, a, method, path)
    }

    fn kite_read(&self, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        self.kite_via(self.read_client(a)?, a, method, path)
    }

    fn kite_via(&self, c: Client, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        Ok(c.request(method, format!("{KITE}{path}"))
            .header("X-Kite-Version", "3")
            .header("Authorization", format!("token {}:{}", a.creds.api_key, a.session)))
    }

    fn angel(&self, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        self.angel_via(self.client(a)?, a, &a.static_ip, method, path)
    }

    fn angel_read(&self, a: &Account, method: Method, path: &str) -> Result<RequestBuilder> {
        let ip = if a.static_ip.is_empty() { self.own_ip.lock().unwrap().clone() } else { a.static_ip.clone() };
        self.angel_via(self.read_client(a)?, a, &ip, method, path)
    }

    fn angel_via(&self, c: Client, a: &Account, public_ip: &str, method: Method, path: &str) -> Result<RequestBuilder> {
        let mut req = c.request(method, format!("{ANGEL}{path}"))
            .header("Content-Type", "application/json").header("Accept", "application/json")
            .header("X-UserType", "USER").header("X-SourceID", "WEB")
            .header("X-ClientLocalIP", "127.0.0.1").header("X-ClientPublicIP", public_ip)
            .header("X-MACAddress", &self.server_mac).header("X-PrivateKey", &a.creds.api_key);
        if !a.session.is_empty() {
            req = req.bearer_auth(a.jwt());
        }
        Ok(req)
    }

    /// Zerodha: `code` is the request_token. Angel One: `code` is the current TOTP.
    ///
    /// A client with no proxy logs in straight from this computer. It can trade only if its static IP is
    /// this computer's public IP.
    pub async fn login(&self, a: &Account, code: &str) -> Result<String> {
        let direct = a.broker != "fake" && a.proxy_url.is_empty() && a.static_ip.is_empty();
        let c = if direct {
            tracing::warn!("account {} has no static IP; it can log in but not trade", a.id);
            self.direct_client()?
        } else {
            self.verify_ip(a).await?;
            self.client(a)?
        };
        self.limits.acquire(&a.broker, a.id, Api::Login).await?;
        match a.broker.as_str() {
            "fake" => Ok("fake-session".into()),
            "zerodha" => {
                let checksum = hex::encode(Sha256::digest(format!("{}{}{}", a.creds.api_key, code, a.creds.api_secret)));
                let req = c.post(format!("{KITE}/session/token")).header("X-Kite-Version", "3")
                    .form(&[("api_key", a.creds.api_key.as_str()), ("request_token", code), ("checksum", &checksum)]);
                let data = reply(req).await.map_err(describe)?;
                if !text(&data["user_id"]).eq_ignore_ascii_case(a.client_id.trim()) {
                    bail!("logged in as {} but this account is {}", text(&data["user_id"]), a.client_id);
                }
                Ok(text(&data["access_token"]))
            }
            "angel" => {
                if self.server_mac.is_empty() {
                    bail!("could not read this computer's MAC address; set SERVER_MAC in .env");
                }
                let mut fresh = a.clone();
                fresh.session.clear();
                // Angel wants a public IP in the header. Without a registered one, use this computer's own.
                let mut public_ip = a.static_ip.clone();
                if public_ip.is_empty() {
                    if let Ok(r) = c.get(&self.ip_check_url).send().await {
                        if let Ok(ip) = r.text().await.unwrap_or_default().trim().parse::<std::net::IpAddr>() {
                            public_ip = ip.to_string();
                            *self.own_ip.lock().unwrap() = public_ip.clone();
                        }
                    }
                }
                let req = self.angel_via(c, &fresh, &public_ip, Method::POST, "/rest/auth/angelbroking/user/v1/loginByPassword")?
                    .json(&json!({"clientcode": a.client_id, "password": a.creds.pin, "totp": code}));
                let data = reply(req).await.map_err(describe)?;
                let (jwt, feed) = (text(&data["jwtToken"]), text(&data["feedToken"]));
                // The feed token goes with the session so the live price feed survives a restart.
                Ok(if feed.is_empty() { jwt } else { format!("{jwt}|{feed}") })
            }
            other => bail!("unknown broker {other}"),
        }
    }

    async fn answer(&self, a: &Account, req: RequestBuilder) -> Result<Value, PlaceError> {
        send_request(req).await.map_err(|f| {
            if f.session_over { self.session_over(a); }
            f.error
        })
    }

    /// The broker no longer accepts this account's login.
    pub fn session_over(&self, a: &Account) {
        let mut ended = self.ended.lock().unwrap();
        if !ended.iter().any(|(id, session)| *id == a.id && *session == a.session) { ended.push((a.id, a.session.clone())); }
    }

    /// The logins found to be over since this was last asked: (account, session).
    pub fn take_ended(&self) -> Vec<(i64, String)> { std::mem::take(&mut *self.ended.lock().unwrap()) }

    pub async fn available_margin(&self, a: &Account, exchange: &str) -> Result<f64> {
        self.limits.acquire(&a.broker, a.id, Api::Funds).await?;
        match a.broker.as_str() {
            "fake" => Ok(a.creds.fake_funds),
            "zerodha" => {
                let segment = if exchange == "MCX" { "commodity" } else { "equity" };
                let d = self.answer(a, self.kite(a, Method::GET, &format!("/user/margins/{segment}"))?).await.map_err(describe)?;
                Ok(num(&d["net"]))
            }
            _ => {
                let d = self.answer(a, self.angel(a, Method::GET, "/rest/secure/angelbroking/user/v1/getRMS")?).await.map_err(describe)?;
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
                let d = self.answer(a, self.kite(a, Method::POST, "/margins/orders")?.json(&body)).await.map_err(describe)?;
                num(&d[0]["total"])
            }
            _ => {
                let body = json!({"positions": [{"exchange": o.exchange, "qty": o.quantity, "price": o.price,
                    "productType": angel_product(&o.product), "token": o.token, "tradeType": o.side,
                    "orderType": if o.order_type == "SL" { "STOPLOSS_LIMIT" } else { "LIMIT" }}]});
                let d = self.answer(a, self.angel(a, Method::POST, "/rest/secure/angelbroking/margin/v1/batch")?.json(&body))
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
                let d = self.answer(a, self.kite(a, Method::POST, "/margins/basket?consider_positions=true")?.json(&body)).await.map_err(describe)?;
                // "initial" is what must be free while the orders are being placed.
                num(&d["initial"]["total"])
            }
            _ => {
                let positions: Vec<Value> = orders.iter().map(|o| json!({"exchange": o.exchange, "qty": o.quantity, "price": o.price,
                    "productType": angel_product(&o.product), "token": o.token, "tradeType": o.side, "orderType": "LIMIT"})).collect();
                let d = self.answer(a, self.angel(a, Method::POST, "/rest/secure/angelbroking/margin/v1/batch")?
                    .json(&json!({"positions": positions}))).await.map_err(describe)?;
                num(&d["totalMarginRequired"])
            }
        };
        if required <= 0.0 {
            bail!("broker returned no margin figure");
        }
        Ok(required)
    }

    pub fn is_live(&self) -> bool { self.live.load(std::sync::atomic::Ordering::Relaxed) }
    pub fn set_live(&self, on: bool) { self.live.store(on, std::sync::atomic::Ordering::Relaxed) }

    /// With live trading off no new order goes out. Stop-losses and targets for what already filled still do,
    /// and changing or cancelling an existing order is always allowed: switching off must never strip protection.
    fn may_place(&self, o: &OrderRow) -> Result<()> {
        if !self.is_live() && o.role != "SL" && o.role != "TGT" {
            bail!("live trading is off");
        }
        Ok(())
    }

    fn angel_body(o: &OrderRow) -> Value {
        json!({"variety": if o.order_type == "SL" { "STOPLOSS" } else { "NORMAL" },
            "tradingsymbol": o.symbol, "symboltoken": o.token, "exchange": o.exchange, "transactiontype": o.side,
            "ordertype": match o.order_type.as_str() { "SL" => "STOPLOSS_LIMIT", "MARKET" => "MARKET", _ => "LIMIT" },
            "producttype": angel_product(&o.product), "duration": "DAY", "price": if o.order_type == "MARKET" { "0".to_string() } else { o.price.to_string() },
            "triggerprice": if o.order_type == "MARKET" { "0".to_string() } else { o.trigger_price.to_string() }, "quantity": o.quantity.to_string(), "ordertag": o.tag})
    }

    /// Returns the broker's order id.
    pub async fn place(&self, a: &Account, o: &OrderRow) -> Result<String, PlaceError> {
        let refuse = |e: anyhow::Error| PlaceError::Rejected(e.to_string());
        if a.broker == "fake" {
            return Ok(self.fake_place(a, o).await);
        }
        self.may_place(o).map_err(refuse)?;
        let data = if a.broker == "zerodha" {
            let mut form = vec![("tradingsymbol", o.symbol.clone()), ("exchange", o.exchange.clone()),
                ("transaction_type", o.side.clone()), ("order_type", o.order_type.clone()),
                ("quantity", o.quantity.to_string()), ("product", o.product.clone()),
                ("price", o.price.to_string()), ("validity", "DAY".into()), ("tag", o.tag.clone())];
            if o.order_type == "SL" {
                form.push(("trigger_price", o.trigger_price.to_string()));
            }
            if o.order_type == "MARKET" {
                form.retain(|f| f.0 != "price");
                form.push(("market_protection", "-1".into())); // the exchange's automatic range
            }
            self.answer(a, self.kite(a, Method::POST, "/orders/regular").map_err(refuse)?.form(&form)).await?
        } else {
            self.answer(a, self.angel(a, Method::POST, "/rest/secure/angelbroking/order/v1/placeOrder")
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
            for (_, mine, b) in self.fake.lock().unwrap().iter_mut() {
                if b.order_id == o.broker_order_id { (mine.quantity, mine.price) = (o.quantity, o.price); }
            }
            // A market order fills at once, except on the account a test names "stuck".
            if o.order_type == "MARKET" {
                if a.name == "stuck" { bail!("fake broker refused"); }
                for (_, _, b) in self.fake.lock().unwrap().iter_mut() {
                    if b.order_id == o.broker_order_id && (b.status == "OPEN" || b.status == "TRIGGER PENDING") {
                        b.status = "COMPLETE".into();
                        b.filled = o.quantity;
                    }
                }
            }
            return Ok(());
        }
        if a.broker == "zerodha" {
            let mut form = vec![("order_type", o.order_type.clone()), ("price", o.price.to_string()),
                ("quantity", o.quantity.to_string()), ("validity", "DAY".to_string())];
            if o.order_type == "SL" {
                form.push(("trigger_price", o.trigger_price.to_string()));
            }
            if o.order_type == "MARKET" {
                form.retain(|f| f.0 != "price");
                form.push(("market_protection", "-1".into())); // the exchange's automatic range
            }
            self.answer(a, self.kite(a, Method::PUT, &format!("/orders/regular/{}", o.broker_order_id))?.form(&form))
                .await.map_err(describe)?;
        } else {
            let mut body = Self::angel_body(o);
            body["orderid"] = json!(o.broker_order_id);
            self.angel_either_variety(a, "/rest/secure/angelbroking/order/v1/modifyOrder", body, o).await?;
        }
        Ok(())
    }

    /// A stop-loss that has been changed to market was placed as variety STOPLOSS. Angel One's documentation does not
    /// say which variety it then wants, so if the first is clearly refused (nothing changed) the other is tried.
    async fn angel_either_variety(&self, a: &Account, path: &str, mut body: Value, o: &OrderRow) -> Result<()> {
        match self.answer(a, self.angel(a, Method::POST, path)?.json(&body)).await {
            Ok(_) => Ok(()),
            Err(PlaceError::Rejected(first)) if o.role == "SL" && o.order_type == "MARKET" => {
                body["variety"] = json!(if body["variety"] == "NORMAL" { "STOPLOSS" } else { "NORMAL" });
                self.answer(a, self.angel(a, Method::POST, path)?.json(&body)).await.map(drop).map_err(|e| anyhow!("{first}; then {}", describe(e)))
            }
            Err(e) => Err(describe(e)),
        }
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
        if a.broker == "zerodha" {
            self.answer(a, self.kite(a, Method::DELETE, &format!("/orders/regular/{}", o.broker_order_id))?).await.map_err(describe)?;
        } else {
            let body = json!({"variety": if o.order_type == "SL" { "STOPLOSS" } else { "NORMAL" }, "orderid": o.broker_order_id});
            self.angel_either_variety(a, "/rest/secure/angelbroking/order/v1/cancelOrder", body, o).await?;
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
            self.kite_read(a, Method::GET, "/orders")?
        } else {
            self.angel_read(a, Method::GET, "/rest/secure/angelbroking/order/v1/getOrderBook")?
        };
        let data = self.answer(a, req).await.map_err(describe)?;
        Ok(data.as_array().map(Vec::as_slice).unwrap_or_default().iter().map(|r| BrokerOrder {
            order_id: text(&r[if zerodha { "order_id" } else { "orderid" }]),
            tag: text(&r[if zerodha { "tag" } else { "ordertag" }]),
            status: plain_status(&text(&r["status"])),
            filled: num(&r[if zerodha { "filled_quantity" } else { "filledshares" }]) as i64,
            avg_price: num(&r[if zerodha { "average_price" } else { "averageprice" }]),
            message: text(&r[if zerodha { "status_message" } else { "text" }]),
            exchange: text(&r["exchange"]),
            symbol: text(&r["tradingsymbol"]),
            product: kite_product(&text(&r[if zerodha { "product" } else { "producttype" }])),
            side: text(&r[if zerodha { "transaction_type" } else { "transactiontype" }]).to_uppercase(),
            ..Default::default()
        }).collect())
    }

    /// The broker's own order book for today, whoever placed the orders (this app, the broker's app or website).
    pub async fn broker_orders(&self, a: &Account) -> Result<Vec<BookRow>> {
        self.limits.acquire(&a.broker, a.id, Api::OrderBook).await?;
        let zerodha = a.broker == "zerodha";
        let req = match a.broker.as_str() {
            "fake" => return Ok(self.fake_book(a.id)),
            "zerodha" => self.kite_read(a, Method::GET, "/orders")?,
            _ => self.angel_read(a, Method::GET, "/rest/secure/angelbroking/order/v1/getOrderBook")?,
        };
        let data = self.answer(a, req).await.map_err(describe)?;
        let mut rows: Vec<BookRow> = data.as_array().map(Vec::as_slice).unwrap_or_default().iter().map(|r| BookRow {
            time: text(&r[if zerodha { "order_timestamp" } else { "updatetime" }]),
            symbol: text(&r["tradingsymbol"]), exchange: text(&r["exchange"]),
            product: text(&r[if zerodha { "product" } else { "producttype" }]),
            side: text(&r[if zerodha { "transaction_type" } else { "transactiontype" }]).to_uppercase(),
            order_type: text(&r[if zerodha { "order_type" } else { "ordertype" }]),
            quantity: num(&r["quantity"]) as i64,
            filled: num(&r[if zerodha { "filled_quantity" } else { "filledshares" }]) as i64,
            price: num(&r["price"]),
            avg_price: num(&r[if zerodha { "average_price" } else { "averageprice" }]),
            status: plain_status(&text(&r["status"])),
            order_id: text(&r[if zerodha { "order_id" } else { "orderid" }]),
            trade_id: String::new(),
            message: text(&r[if zerodha { "status_message" } else { "text" }]),
            trigger: num(&r[if zerodha { "trigger_price" } else { "triggerprice" }]),
            tag: text(&r[if zerodha { "tag" } else { "ordertag" }]),
        }).collect();
        rows.reverse(); // newest first
        Ok(rows)
    }

    /// The broker's own trade book for today: each fill.
    pub async fn broker_trades(&self, a: &Account) -> Result<Vec<BookRow>> {
        self.limits.acquire(&a.broker, a.id, Api::TradeBook).await?;
        let zerodha = a.broker == "zerodha";
        let req = match a.broker.as_str() {
            "fake" => return Ok(vec![]),
            "zerodha" => self.kite_read(a, Method::GET, "/trades")?,
            _ => self.angel_read(a, Method::GET, "/rest/secure/angelbroking/order/v1/getTradeBook")?,
        };
        let data = self.answer(a, req).await.map_err(describe)?;
        let mut rows: Vec<BookRow> = data.as_array().map(Vec::as_slice).unwrap_or_default().iter().map(|r| BookRow {
            time: text(&r[if zerodha { "fill_timestamp" } else { "filltime" }]),
            symbol: text(&r["tradingsymbol"]), exchange: text(&r["exchange"]),
            product: text(&r[if zerodha { "product" } else { "producttype" }]),
            side: text(&r[if zerodha { "transaction_type" } else { "transactiontype" }]).to_uppercase(),
            order_type: String::new(),
            quantity: num(&r[if zerodha { "quantity" } else { "fillsize" }]) as i64,
            filled: num(&r[if zerodha { "quantity" } else { "fillsize" }]) as i64,
            price: num(&r[if zerodha { "average_price" } else { "fillprice" }]),
            avg_price: num(&r[if zerodha { "average_price" } else { "fillprice" }]),
            status: String::new(),
            order_id: text(&r[if zerodha { "order_id" } else { "orderid" }]),
            trade_id: text(&r[if zerodha { "trade_id" } else { "fillid" }]),
            message: String::new(),
            trigger: 0.0,
            tag: String::new(),
        }).collect();
        rows.reverse();
        Ok(rows)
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
                Position { exchange, symbol, product, quantity, avg_price, ltp, pnl, multiplier: 1.0, token: String::new(), lot_size: None }
            }).collect());
        }
        let zerodha = a.broker == "zerodha";
        let req = if zerodha {
            self.kite_read(a, Method::GET, "/portfolio/positions")?
        } else {
            self.angel_read(a, Method::GET, "/rest/secure/angelbroking/order/v1/getPosition")?
        };
        let data = self.answer(a, req).await.map_err(describe)?;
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
            token: if zerodha { String::new() } else { text(&p["symboltoken"]) },
            lot_size: None,
        }).collect())
    }

    fn fake_book(&self, account: i64) -> Vec<BookRow> {
        let ist = chrono::FixedOffset::east_opt(19_800).unwrap();
        let time = chrono::Utc::now().with_timezone(&ist).format("%Y-%m-%d %H:%M:%S").to_string();
        self.fake.lock().unwrap().iter().filter(|x| x.0 == account).map(|(_, o, b)| BookRow {
            time: time.clone(), symbol: o.symbol.clone(), exchange: o.exchange.clone(), product: o.product.clone(), side: o.side.clone(),
            order_type: o.order_type.clone(), quantity: o.quantity, filled: b.filled, price: o.price, avg_price: b.avg_price, status: b.status.clone(),
            order_id: b.order_id.clone(), trade_id: String::new(), message: String::new(), trigger: o.trigger_price, tag: b.tag.clone(),
        }).collect()
    }

    /// Test mode only: what an order websocket would have pushed since the `seen`th order.
    #[cfg(test)]
    pub fn fake_since(&self, seen: usize) -> Vec<(i64, BrokerOrder)> {
        self.fake.lock().unwrap().iter().skip(seen).map(|x| (x.0, x.2.clone())).collect()
    }

    /// Test mode only: an order the user places in the broker's own app, filled at once.
    #[cfg(test)]
    pub fn fake_manual(&self, account: i64, like: &OrderRow, side: &str, quantity: i64) {
        let order = OrderRow { side: side.into(), quantity, order_type: "LIMIT".into(), ..like.clone() };
        let mut book = self.fake.lock().unwrap();
        let id = format!("MANUAL{}", book.len());
        book.push((account, order, BrokerOrder { order_id: id, tag: String::new(), status: "COMPLETE".into(), filled: quantity, avg_price: like.price, ..Default::default() }));
    }

    /// Simulated exchange: most orders fill, some fill partly, some stay open.
    async fn fake_place(&self, a: &Account, o: &OrderRow) -> String {
        tokio::time::sleep(Duration::from_millis(40 + (a.id as u64 * 7) % 80)).await;
        let filled = match a.id % 10 {
            _ if o.order_type == "SL" || o.role == "TGT" => 0, // exits rest until something moves them
            0 => 0,
            5 => o.quantity / o.qty_per_lot / 2 * o.qty_per_lot,
            _ => o.quantity,
        };
        let id = format!("F{}", o.tag);
        let status = if o.order_type == "SL" { "TRIGGER PENDING" } else if filled == o.quantity { "COMPLETE" } else { "OPEN" };
        self.fake.lock().unwrap().push((a.id, o.clone(), BrokerOrder {
            order_id: id.clone(), tag: o.tag.clone(), status: status.into(), filled,
            avg_price: if filled > 0 { o.price } else { 0.0 }, ..Default::default()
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

/// Why a request failed, and whether the broker says the login itself is over.
struct Failure { error: PlaceError, session_over: bool }

/// Sends a request and returns the `data` field. Separates a clear refusal from an unknown outcome.
async fn send_request(req: RequestBuilder) -> Result<Value, Failure> {
    let res = req.send().await.map_err(|e| Failure { error: PlaceError::Unknown(e.without_url().to_string()), session_over: false })?;
    let status = res.status().as_u16();
    judge(status, res.json().await.ok())
}

/// For logging in, where there is no session to lose.
async fn reply(req: RequestBuilder) -> Result<Value, PlaceError> { send_request(req).await.map_err(|f| f.error) }

/// Reads a broker's answer. `body` is none when it was not readable.
/// Zerodha: https://kite.trade/docs/connect/v3/exceptions/  Angel One: https://smartapi.angelbroking.com/docs/Exceptions
fn judge(status: u16, body: Option<Value>) -> Result<Value, Failure> {
    let failure = |error, session_over| Err(Failure { error, session_over });
    let Some(body) = body else {
        // 401, 403 and 429 are refusals at the door (session or rate limit), so no order was created.
        let msg = format!("unreadable reply (HTTP {status})");
        let error = if [401, 403, 429].contains(&status) { PlaceError::Rejected(msg) } else { PlaceError::Unknown(msg) };
        return failure(error, false);
    };
    let ok = body["status"] == json!("success") || body["status"] == json!(true);
    if ok && (200..300).contains(&status) {
        return Ok(body["data"].clone());
    }
    // Angel One spells it `errorcode` in order replies and `errorCode` when it turns a token away.
    let code = text(if body["errorcode"].is_null() { &body["errorCode"] } else { &body["errorcode"] });
    let kind = text(&body["error_type"]);
    let mut message = text(&body["message"]);
    if message.is_empty() { message = format!("HTTP {status}"); }
    if !code.is_empty() { message = format!("{message} ({code})"); }
    if status == 429 { message = format!("{message} (HTTP 429)"); }
    // Invalid, expired or missing token, an ended session, or a client no longer logged in.
    let session_over = kind == "TokenException" || ["AG8001", "AG8002", "AG8003", "AB1010", "AB1011"].contains(&code.as_str());
    // These do not say the order was not taken: the broker could not reach or understand its own order system,
    // or does not know what went wrong. Such an order is never sent again by itself.
    let unclear = status >= 500 || ["NetworkException", "DataException", "GeneralException"].contains(&kind.as_str())
        || ["AB1004", "AB2000", "AB2001"].contains(&code.as_str());
    failure(if unclear && !session_over { PlaceError::Unknown(message) } else { PlaceError::Rejected(message) }, session_over)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documented_broker_errors_are_read_correctly() {
        let read = |status, body: &str| match judge(status, serde_json::from_str(body).ok()) {
            Ok(_) => ("ok", false, String::new()),
            Err(Failure { error: PlaceError::Rejected(m), session_over }) => ("rejected", session_over, m),
            Err(Failure { error: PlaceError::Unknown(m), session_over }) => ("unknown", session_over, m),
        };
        let kind = |status, body: &str| { let r = read(status, body); (r.0, r.1) };
        assert_eq!(kind(200, r#"{"status":true,"data":{"orderid":"1"}}"#), ("ok", false));
        assert_eq!(kind(200, r#"{"status":"success","data":{"order_id":"1"}}"#), ("ok", false));
        // The login is over.
        assert_eq!(kind(403, r#"{"status":"error","message":"Incorrect api_key or access_token.","error_type":"TokenException"}"#), ("rejected", true));
        for code in ["AG8001", "AG8002", "AG8003", "AB1010", "AB1011"] {
            assert_eq!(kind(200, &format!(r#"{{"success":false,"message":"Invalid Token","errorCode":"{code}","data":""}}"#)), ("rejected", true), "{code}");
            assert_eq!(kind(200, &format!(r#"{{"status":false,"message":"x","errorcode":"{code}"}}"#)), ("rejected", true), "{code}");
        }
        // Clear refusals.
        for body in [r#"{"status":"error","message":"Insufficient funds","error_type":"MarginException"}"#,
            r#"{"status":"error","message":"Bad value","error_type":"InputException"}"#,
            r#"{"status":false,"message":"Symbol Not Found","errorcode":"AB1009"}"#] {
            assert_eq!(kind(400, body), ("rejected", false), "{body}");
        }
        // The order may exist.
        for body in [r#"{"status":"error","message":"m","error_type":"NetworkException"}"#, r#"{"status":"error","message":"m","error_type":"DataException"}"#,
            r#"{"status":"error","message":"m","error_type":"GeneralException"}"#, r#"{"status":false,"message":"m","errorcode":"AB1004"}"#,
            r#"{"status":false,"message":"m","errorcode":"AB2000"}"#, r#"{"status":false,"message":"m","errorcode":"AB2001"}"#] {
            assert_eq!(kind(200, body), ("unknown", false), "{body}");
        }
        assert_eq!(kind(502, "bad gateway"), ("unknown", false));
        assert_eq!(kind(403, "Access denied because of exceeding access rate"), ("rejected", false), "a rate limit is not a lost login");
        assert!(crate::engine::rate_limited(&read(429, r#"{"status":"error","message":"slow down"}"#).2));
        assert_eq!(read(200, r#"{"status":false,"message":"Symbol Not Found","errorcode":"AB1009"}"#).2, "Symbol Not Found (AB1009)");
    }

    #[test]
    fn switching_live_off_stops_new_orders_but_not_protection() {
        let brokers = Brokers::new(true, String::new(), String::new());
        let order = |role: &str| OrderRow { id: 0, batch: String::new(), account_id: 1, account: String::new(), tag: String::new(), broker_order_id: String::new(),
            exchange: "NFO".into(), symbol: "X".into(), token: "1".into(), side: "BUY".into(), product: "MIS".into(), order_type: "LIMIT".into(), quantity: 1, price: 1.0,
            trigger_price: 0.0, status: String::new(), filled: 0, avg_price: 0.0, message: String::new(), latency_ms: 0, created: String::new(),
            instrument_id: String::new(), display: String::new(), qty_per_lot: 1, role: role.into(), parent_tag: String::new(), sl_rule: String::new(), outside: 0 };
        assert!(brokers.may_place(&order("ENTRY")).is_ok());
        brokers.set_live(false);
        assert!(brokers.may_place(&order("ENTRY")).is_err() && brokers.may_place(&order("")).is_err());
        assert!(brokers.may_place(&order("SL")).is_ok() && brokers.may_place(&order("TGT")).is_ok());
    }

    #[test]
    fn no_proxy_is_allowed_only_on_this_servers_own_ip() {
        let brokers = Brokers::new(false, String::new(), String::new());
        let account = |ip: &str, proxy: &str| Account { id: 1, name: "a".into(), broker: "angel".into(), client_id: "A".into(), multiplier: 1.0,
            enabled: true, static_ip: ip.into(), family_group: String::new(), proxy_url: proxy.into(), creds: Default::default(),
            session: String::new(), session_day: String::new() };
        assert!(brokers.client(&account("203.0.113.5", "")).is_err(), "server IP not known yet");
        *brokers.own_ip.lock().unwrap() = "203.0.113.5".into();
        assert!(brokers.client(&account("203.0.113.5", "")).is_ok());
        assert!(brokers.client(&account("198.51.100.7", "")).unwrap_err().to_string().starts_with("proxy required"));
        assert!(brokers.client(&account("", "")).is_err());
        assert!(brokers.client(&account("198.51.100.7", "http://198.51.100.7:3128")).is_ok());
    }
}
