mod basket;
mod book;
mod broker;
mod db;
mod engine;
mod feed;
mod guard;
mod funds;
mod instruments;
mod limits;
mod store;
mod writer;
mod stream;
mod sync;
mod totp;

use anyhow::{bail, Context, Result};
use axum::{extract::{Path, Query, Request, State}, http::{header, StatusCode}, middleware::{self, Next},
    response::{IntoResponse, Response}, routing::{get, patch, post}, Json, Router};
use db::{Account, Creds};
use basket::BasketTicket;
use engine::{Engine, Ticket};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::{Arc, RwLock}};
use instruments::{Kind, Master};
use tower_http::services::ServeDir;

type App = State<Arc<Engine>>;

struct Instruments {
    dir: PathBuf,
    master: RwLock<Option<Arc<Master>>>,
    last_error: RwLock<String>,
    /// Only one download at a time.
    loading: tokio::sync::Mutex<()>,
}
type Ins = State<Arc<Instruments>>;

impl Instruments {
    fn current(&self) -> Option<Arc<Master>> { self.master.read().unwrap().clone() }

    async fn reload(&self, force: bool) -> Result<()> {
        let _one = self.loading.lock().await;
        let previous = self.current().map_or(0, |m| m.report.total);
        match instruments::load(self.dir.clone(), db::today(), force, previous).await {
            Ok(m) => {
                tracing::info!("instruments {}: {} total, {} on both brokers, {} conflicts", m.date, m.report.total, m.report.both_brokers, m.report.conflicts);
                *self.master.write().unwrap() = Some(Arc::new(m));
                self.last_error.write().unwrap().clear();
                Ok(())
            }
            Err(e) => {
                *self.last_error.write().unwrap() = format!("{e:#}");
                Err(e)
            }
        }
    }
}

fn loaded(i: &Instruments) -> Result<Arc<Master>> {
    i.current().context("instrument master is not loaded yet")
}

async fn instrument_status(State(i): Ins) -> Reply {
    let m = i.current();
    Ok(Json(json!({"date": m.as_ref().map(|m| &m.date), "stale": m.as_ref().is_none_or(|m| m.date != db::today()),
        "report": m.as_ref().map(|m| &m.report), "error": *i.last_error.read().unwrap()})))
}

#[derive(Deserialize)]
struct Search { q: String, exchange: Option<String>, kind: Option<Kind>, limit: Option<usize> }
async fn instrument_search(State(i): Ins, Query(s): Query<Search>) -> Reply {
    let m = loaded(&i)?;
    Ok(Json(json!(m.search(&s.q, s.exchange.as_deref(), s.kind, s.limit.unwrap_or(20).min(200)))))
}

async fn instrument_get(State(i): Ins, Path(id): Path<String>) -> Reply {
    let m = loaded(&i)?;
    Ok(Json(json!(m.get(&id).context("unknown instrument id")?)))
}

async fn instrument_refresh(State(i): Ins) -> Reply {
    i.reload(true).await?;
    instrument_status(State(i)).await
}
struct Fail(anyhow::Error);
impl<E: Into<anyhow::Error>> From<E> for Fail {
    fn from(e: E) -> Self { Fail(e.into()) }
}
impl IntoResponse for Fail {
    fn into_response(self) -> Response {
        (StatusCode::BAD_REQUEST, Json(json!({"error": self.0.to_string()}))).into_response()
    }
}
type Reply = Result<Json<Value>, Fail>;

/// The account list only says whether a secret is saved. `secrets` returns one account's values on request.
fn public(a: &Account, server_ip: &str, margin_free: Option<f64>) -> Value {
    let login_url = (a.broker == "zerodha").then(|| format!("https://kite.zerodha.com/connect/login?v=3&api_key={}", a.creds.api_key));
    json!({"id": a.id, "name": a.name, "broker": a.broker, "client_id": a.client_id, "multiplier": a.multiplier,
        "margin_free": margin_free, "can_trade": db::can_trade(a) && (a.broker == "fake" || !a.proxy_url.is_empty() || a.static_ip == server_ip), "enabled": a.enabled, "static_ip": a.static_ip, "family_group": a.family_group, "logged_in": a.logged_in(), "login_url": login_url,
        "fake_funds": a.creds.fake_funds, "has_api_key": !a.creds.api_key.is_empty(), "has_api_secret": !a.creds.api_secret.is_empty(),
        "has_pin": !a.creds.pin.is_empty(), "has_totp_secret": !a.creds.totp_secret.is_empty(), "has_proxy_url": !a.proxy_url.is_empty()})
}

async fn list_accounts(State(e): App) -> Reply {
    let ip = e.brokers.own_ip();
    Ok(Json(json!({"live": e.brokers.is_live(), "accounts": e.db.accounts()?.iter().map(|a| public(a, &ip, e.margin_free(a.id))).collect::<Vec<_>>()})))
}

async fn secrets(State(e): App, Path(id): Path<i64>) -> Result<impl IntoResponse, Fail> {
    let a = e.db.account(id)?;
    tracing::info!("credentials of account {id} shown");
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(json!({"proxy_url": a.proxy_url, "api_key": a.creds.api_key,
        "api_secret": a.creds.api_secret, "pin": a.creds.pin, "totp_secret": a.creds.totp_secret}))))
}

#[derive(Deserialize)]
struct Seen { orders: Option<u64>, accounts: Option<u64>, positions: Option<u64>, skip_positions: Option<u8> }

/// Everything the screen shows. Waits until something differs from what the browser has (long poll),
/// then returns only the sections that changed.
async fn snapshot(State((e, i)): Both, Query(seen): Query<Seen>) -> Reply {
    *e.screen_seen.lock().unwrap() = Some(std::time::Instant::now());
    let mut revs = e.db.revisions();
    // Off the Positions screen, price ticks must not wake the browser or make it take in every position again.
    let skip = seen.skip_positions == Some(1) && seen.positions.is_some();
    let stale = |r: &db::Revs| seen.orders != Some(r.orders) || seen.accounts != Some(r.accounts) || (!skip && seen.positions != Some(r.positions));
    let _ = tokio::time::timeout(std::time::Duration::from_secs(20), revs.wait_for(stale)).await;
    // With thousands of orders each reply is a lot of work; changes that come together go out in one.
    if seen.orders.is_some() && seen.orders != Some(revs.borrow().orders) && e.db.scan(|orders| orders.count()) > 2000 {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    // Counters are read before the data, so a change made in between is sent again next time.
    let mut now = *revs.borrow();
    if let (true, Some(had)) = (skip, seen.positions) { now.positions = had; } // still owed to the browser
    let mut out = json!({"rev": now, "live": e.brokers.is_live(), "margin_use": e.db.margin_use()});
    if seen.accounts != Some(now.accounts) {
        let ip = e.brokers.own_ip();
        out["accounts"] = e.db.accounts()?.iter().map(|a| public(a, &ip, e.margin_free(a.id))).collect();
    }
    if seen.orders != Some(now.orders) {
        let changed = e.db.changed_since(seen.orders);
        let mut orders = e.db.orders()?; // the alerts need every order
        let mut alerts = e.login_alerts(&orders);
        alerts.extend(e.guard_alerts(&orders)); // skipped stop-losses first
        alerts.extend(e.sync_alerts());
        alerts.extend(basket::alerts(&orders)); // needs every order
        out["alerts"] = json!(alerts);
        if let Some(ids) = &changed { orders.retain(|o| ids.contains(&o.id)); }
        out["orders_partial"] = json!(changed.is_some());
        out["orders"] = json!(orders);
    }
    if !skip && seen.positions != Some(now.positions) {
        let mut holdings = e.holdings.lock().unwrap().clone();
        if let Some(master) = i.current() {
            let prices = e.ltp.lock().unwrap();
            for p in holdings.values_mut().flat_map(|h| &mut h.positions) {
                p.lot_size = master.lot_size(&p.exchange, &p.symbol);
                // A live price from the market feed replaces the one read with the position.
                if let Some(price) = feed::exchange_type(&p.exchange).and_then(|t| prices.get(&format!("{t}|{}", p.token))) { p.ltp = Some(*price); }
            }
        }
        out["positions"] = json!(holdings);
    }
    out["streams"] = json!({"orders": e.order_streams.lock().unwrap().iter().collect::<Vec<_>>(),
        "prices": e.prices_live.load(std::sync::atomic::Ordering::Relaxed)});
    Ok(Json(out))
}

async fn refresh_positions(State(e): App) -> Reply {
    e.refresh_positions()?;
    Ok(Json(json!({})))
}

#[derive(Deserialize)]
struct NewAccount {
    name: String, broker: String, client_id: String, multiplier: f64,
    #[serde(default)] static_ip: String, #[serde(default)] family_group: String, #[serde(default)] proxy_url: String,
    #[serde(default)] creds: Creds,
    enabled: Option<bool>,
}

fn check_multiplier(m: f64) -> Result<()> {
    if !(m.is_finite() && m > 0.0 && m <= 1000.0) { bail!("multiplier must be between 0 and 1000"); }
    Ok(())
}

async fn add_account(State(e): App, Json(n): Json<NewAccount>) -> Reply {
    check_multiplier(n.multiplier)?;
    if !["fake", "zerodha", "angel"].contains(&n.broker.as_str()) { return Err(anyhow::anyhow!("unknown broker").into()); }
    if n.name.trim().is_empty() || n.client_id.trim().is_empty() { return Err(anyhow::anyhow!("name and client id are required").into()); }
    let id = e.db.add_account(&Account { id: 0, name: n.name.trim().into(), broker: n.broker, client_id: n.client_id.trim().into(),
        multiplier: n.multiplier, enabled: n.enabled.unwrap_or(true), static_ip: n.static_ip.trim().into(), family_group: n.family_group.trim().into(),
        proxy_url: n.proxy_url.trim().into(), creds: n.creds, session: String::new(), session_day: String::new() })?;
    Ok(Json(json!({"id": id})))
}

/// One or more fields of an account; missing fields are left as they are.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    name: Option<String>, broker: Option<String>, client_id: Option<String>, multiplier: Option<f64>, enabled: Option<bool>,
    static_ip: Option<String>, family_group: Option<String>, proxy_url: Option<String>,
    api_key: Option<String>, api_secret: Option<String>, pin: Option<String>, totp_secret: Option<String>, fake_funds: Option<f64>,
}

async fn change_account(State(e): App, Path(id): Path<i64>, Json(c): Json<Change>) -> Reply {
    e.db.edit_account(id, |a| {
        let trimmed = |v: String| v.trim().to_string();
        if let Some(v) = c.name.map(trimmed) { if v.is_empty() { bail!("name cannot be empty"); } a.name = v; }
        if let Some(v) = c.client_id.map(trimmed) { if v.is_empty() { bail!("client id cannot be empty"); } a.client_id = v; }
        if let Some(v) = c.broker { if !["fake", "zerodha", "angel"].contains(&v.as_str()) { bail!("broker must be fake, zerodha or angel"); } a.broker = v; }
        if let Some(v) = c.multiplier { check_multiplier(v)?; a.multiplier = v; }
        if let Some(v) = c.enabled { a.enabled = v; }
        if let Some(v) = c.static_ip.map(trimmed) {
            if !v.is_empty() && v.parse::<std::net::IpAddr>().is_err() { bail!("static IP is not a valid IP address"); }
            a.static_ip = v;
        }
        if let Some(v) = c.family_group.map(trimmed) { a.family_group = v; }
        if let Some(v) = c.proxy_url.map(trimmed) { a.proxy_url = v; }
        if let Some(v) = c.api_key.map(trimmed) { a.creds.api_key = v; }
        if let Some(v) = c.api_secret.map(trimmed) { a.creds.api_secret = v; }
        if let Some(v) = c.pin.map(trimmed) { a.creds.pin = v; }
        if let Some(v) = c.totp_secret.map(trimmed) {
            if !v.is_empty() { totp::now(&v)?; } // refuse a secret that cannot make a code
            a.creds.totp_secret = v;
        }
        if let Some(v) = c.fake_funds { if !(v.is_finite() && v >= 0.0) { bail!("funds cannot be negative"); } a.creds.fake_funds = v; }
        Ok(())
    })?;
    e.account_changed(id); // a new key or proxy logs it out
    Ok(Json(json!({})))
}
/// The broker's own order book and trade book for one client. Needs no proxy: only placing, changing and cancelling do.
async fn books(State(e): App, Path(id): Path<i64>) -> Reply {
    let a = e.db.account(id)?;
    if !a.logged_in() { return Err(anyhow::anyhow!("not logged in today").into()); }
    let (mut orders, trades) = tokio::join!(e.brokers.broker_orders(&a), e.brokers.broker_trades(&a));
    if let Ok(rows) = &mut orders { e.overlay(a.id, rows); }
    Ok(Json(json!({
        "orders": orders.as_ref().ok(), "orders_error": orders.as_ref().err().map(|e| e.to_string()),
        "trades": trades.as_ref().ok(), "trades_error": trades.as_ref().err().map(|e| e.to_string()),
    })))
}

#[derive(Deserialize)]
struct BooksSeen { since: Option<u64> }

/// Answers when any broker order update has arrived since `since` (or after a wait), so the screen reloads on events.
async fn books_wait(State(e): App, Path(id): Path<i64>, Query(s): Query<BooksSeen>) -> Reply {
    let mut revs = e.db.revisions();
    let live = e.order_streams.lock().unwrap().contains(&id);
    // With the live stream connected, wait long; without it, come back sooner so the screen can poll.
    let wait = std::time::Duration::from_secs(if live { 25 } else { 10 });
    let _ = tokio::time::timeout(wait, revs.wait_for(|r| s.since.is_some() && s.since != Some(r.books))).await;
    let rev = revs.borrow().books;
    Ok(Json(json!({"rev": rev, "live": e.order_streams.lock().unwrap().contains(&id), "changes": e.pushed_for(id)})))
}

async fn remove_account(State(e): App, Path(id): Path<i64>) -> Reply {
    e.db.delete_account(id)?;
    Ok(Json(json!({})))
}

#[derive(Deserialize)]
struct Login { #[serde(default)] code: String }
async fn login(State(e): App, Path(id): Path<i64>, Json(l): Json<Login>) -> Reply {
    let account = e.db.account(id)?;
    // Accounts are saved field by field, so the full static IP rule is checked here before first use.
    let others: Vec<Account> = e.db.accounts()?.into_iter().filter(|a| a.id != id).collect();
    db::check_login_rule(&others, &account)?;
    // Angel One with a saved TOTP secret: make the current code here, so no one has to type it.
    let code = match l.code.trim() {
        "" if account.broker == "angel" && !account.creds.totp_secret.is_empty() => totp::now(&account.creds.totp_secret)?,
        typed => typed.to_string(),
    };
    let token = e.brokers.login(&account, &code).await?;
    if token.is_empty() { return Err(anyhow::anyhow!("broker returned no session").into()); }
    e.db.set_session(id, &token)?;
    e.account_changed(id);
    Ok(Json(json!({})))
}

type Both = State<(Arc<Engine>, Arc<Instruments>)>;

async fn preview(State((e, i)): Both, Json(t): Json<Ticket>) -> Reply {
    let master = loaded(&i)?;
    let instrument = master.get(&t.instrument_id).context("unknown instrument id")?.clone();
    let (plan_id, lines) = e.preview(t, instrument.clone(), master.date == db::today()).await?;
    Ok(Json(json!({"plan_id": plan_id, "instrument": instrument, "lines": lines})))
}
#[derive(Deserialize)]
struct Send { plan_id: String }
/// Work that moves money runs on its own: closing or reloading the screen must not stop it half way.
async fn finish<T: std::marker::Send + 'static>(work: impl std::future::Future<Output = Result<T>> + std::marker::Send + 'static) -> Result<T> {
    tokio::spawn(work).await.context("the work stopped unexpectedly")?
}

async fn send(State(e): App, Json(s): Json<Send>) -> Reply {
    Ok(Json(json!({"orders": finish(async move { e.send(&s.plan_id).await }).await?})))
}
async fn orders(State(e): App) -> Reply {
    Ok(Json(json!(e.db.orders()?)))
}
async fn refresh(State(e): App) -> Reply {
    Ok(Json(json!({"errors": e.refresh().await?})))
}
#[derive(Deserialize)]
struct Bulk { batch: Option<String>, price: Option<f64>, #[serde(default)] trigger_price: f64, #[serde(default)] stops: bool }
async fn cancel(State(e): App, Json(b): Json<Bulk>) -> Reply {
    Ok(Json(json!({"errors": finish(async move { e.bulk(b.batch.as_deref(), None, b.stops && b.batch.is_some()).await }).await?})))
}
async fn modify(State((e, i)): Both, Json(b): Json<Bulk>) -> Reply {
    let (Some(batch), Some(price)) = (b.batch.as_deref(), b.price) else { return Err(anyhow::anyhow!("batch and price are required").into()) };
    // Only the entry orders are re-priced; a basket's stop-losses and targets keep their own prices.
    let order = e.db.orders()?.into_iter().find(|o| o.batch == batch && o.role != "SL" && o.role != "TGT").context("batch not found")?;
    if !order.role.is_empty() {
        return Err(anyhow::anyhow!("a basket has a different price on every leg; change them in the broker app, or cancel and send again").into());
    }
    let master = loaded(&i)?;
    let instrument = master.get(&order.instrument_id).context("instrument is no longer listed")?;
    engine::check_price(instrument, price)?;
    if order.order_type == "SL" { engine::check_price(instrument, b.trigger_price)?; }
    let (batch, trigger) = (batch.to_string(), b.trigger_price);
    Ok(Json(json!({"errors": finish(async move { e.bulk(Some(&batch), Some((price, trigger)), false).await }).await?})))
}

async fn basket_preview(State((e, i)): Both, Json(t): Json<BasketTicket>) -> Reply {
    let master = loaded(&i)?;
    let instruments = t.legs.iter().map(|l| master.get(&l.instrument_id).cloned().context("unknown instrument id"))
        .collect::<Result<Vec<_>>>()?;
    let (plan_id, lines) = e.preview_basket(t, instruments, master.date == db::today()).await?;
    Ok(Json(json!({"plan_id": plan_id, "lines": lines})))
}
async fn basket_send(State(e): App, Json(s): Json<Send>) -> Reply {
    Ok(Json(json!({"orders": finish(async move { e.send_basket(&s.plan_id).await }).await?})))
}
#[derive(Deserialize)]
struct Batch { batch: String }
async fn retry_stops(State(e): App, Json(b): Json<Batch>) -> Reply {
    Ok(Json(json!({"orders": finish(async move { e.retry_stops(&b.batch).await }).await?})))
}
async fn alerts(State(e): App) -> Reply {
    let orders = e.db.orders()?;
    let mut alerts = e.login_alerts(&orders);
    alerts.extend(e.guard_alerts(&orders));
    alerts.extend(e.sync_alerts());
    alerts.extend(basket::alerts(&orders));
    Ok(Json(json!(alerts)))
}

#[derive(Deserialize)]
struct Switch { on: bool }
async fn set_live(State(e): App, Json(s): Json<Switch>) -> Reply {
    e.db.set_live_switch(s.on)?; // saved first, so what is in force is what comes back after a restart
    e.brokers.set_live(s.on);
    tracing::warn!("live trading switched {} from the screen", if s.on { "ON" } else { "OFF" });
    Ok(Json(json!({"live": s.on})))
}

/// Logs any request that took long, except the two that wait for news on purpose.
async fn time_it(req: Request, next: Next) -> Response {
    let (method, path, start) = (req.method().clone(), req.uri().path().to_string(), std::time::Instant::now());
    let reply = next.run(req).await;
    let took = start.elapsed().as_millis();
    if took > 300 && !path.ends_with("/snapshot") && !path.ends_with("books-wait") { tracing::warn!("slow: {method} {path} took {took} ms"); }
    reply
}

#[derive(Deserialize)]
struct Share { percent: u32 }
async fn set_margin_use(State(e): App, Json(s): Json<Share>) -> Reply {
    e.db.set_margin_use(s.percent)?;
    Ok(Json(json!({"margin_use": s.percent})))
}

#[derive(Deserialize)]
struct Nonce { nonce: String }
/// Proof of knowing the app password, over a number the asker chose. Open to anyone; says nothing without it.
async fn whoami(State(password): State<Arc<str>>, Query(n): Query<Nonce>) -> Reply {
    use hmac::Mac;
    if n.nonce.len() > 64 { return Err(anyhow::anyhow!("too long").into()); }
    let mut mac = hmac::Hmac::<Sha256>::new_from_slice(password.as_bytes()).map_err(|_| anyhow::anyhow!("bad password"))?;
    mac.update(n.nonce.as_bytes());
    Ok(Json(json!({"proof": hex::encode(mac.finalize().into_bytes())})))
}

async fn auth(State(expected): State<Arc<[u8]>>, req: Request, next: Next) -> Response {
    let given = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    // Compare digests so timing does not reveal the password.
    match given {
        Some(t) if Sha256::digest(t.as_bytes())[..] == expected[..] => next.run(req).await,
        _ => (StatusCode::UNAUTHORIZED, Json(json!({"error": "wrong app password"}))).into_response(),
    }
}

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// The Windows allocator slows down when many threads allocate at once, as they do when orders go out.
#[global_allocator]
static MEMORY: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> Result<()> {
    // Log lines are written by a thread of their own, so a slow disk or console never holds up an order.
    let (log, _flush) = tracing_appender::non_blocking(std::io::stdout());
    tracing_subscriber::fmt().with_writer(log).init();
    let token = std::env::var("APP_TOKEN").context("APP_TOKEN is required")?;
    if token.len() < 12 { bail!("APP_TOKEN must be at least 12 characters"); }
    let key = hex::decode(std::env::var("MASTER_KEY").context("MASTER_KEY is required")?).context("MASTER_KEY must be hex")?;
    let live = env("LIVE_TRADING", "false") == "true";
    let ins = Arc::new(Instruments { dir: env("INSTRUMENT_DIR", "data/instruments").into(), master: Default::default(),
        last_error: Default::default(), loading: Default::default() });
    // Load in the background, and pick up the new files each morning after 08:30 IST.
    let daily = ins.clone();
    tokio::spawn(async move {
        // The day whose list has been looked at since 08:30, when the new one is surely out.
        let mut checked = String::new();
        loop {
            let ist = chrono::FixedOffset::east_opt(19_800).unwrap();
            let now = chrono::Utc::now().with_timezone(&ist).format("%H:%M").to_string();
            let morning = now.as_str() >= "08:30" && checked != db::today();
            if daily.current().is_none() || morning {
                match daily.reload(false).await {
                    Ok(()) if morning => checked = db::today(),
                    Ok(()) => {}
                    Err(e) => tracing::error!("instrument load failed: {e:#}"),
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
        }
    });
    // One engine per set of data: a second would place every stop-loss again. Both checks come before anything starts.
    let database_path = env("DB_PATH", "trade.db");
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(format!("{database_path}.lock"))?;
    if lock.try_lock().is_err() { bail!("another engine is already using {database_path}"); }
    let bind = env("BIND", "127.0.0.1:8080");
    let listener = tokio::net::TcpListener::bind(&bind).await.with_context(|| format!("cannot listen on {bind}"))?;
    let database = db::Db::open(&database_path, &key)?;
    // The switch on the screen wins over .env once it has been used.
    let live = database.live_switch().unwrap_or(live);
    let mut engine = Engine::new(
        database,
        broker::Brokers::new(live, env("IP_CHECK_URL", "https://api.ipify.org"), env("SERVER_MAC", "")),
    );
    Arc::get_mut(&mut engine).expect("not shared yet").angel_commodity = env("ANGEL_COMMODITY", "false") == "true";
    // Accounts without a proxy trade only from this server's own IP, so it is looked up before anything is watched.
    if let Err(e) = engine.brokers.detect_own_ip().await { tracing::warn!("{e:#}"); }
    let checker = engine.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            if let Err(e) = checker.brokers.detect_own_ip().await { tracing::warn!("{e:#}"); }
        }
    });
    // Fills and stop-losses are handled whether or not a browser is open.
    tokio::spawn(engine.clone().watch());
    tokio::spawn(stream::supervise(engine.clone()));
    tokio::spawn(feed::supervise(engine.clone()));
    tokio::spawn(engine.clone().guard_stops());
    tokio::spawn(engine.clone().sync_brokers());
    tokio::spawn(engine.clone().keep_funds_current());
    let digest: Arc<[u8]> = Sha256::digest(token.as_bytes()).to_vec().into();
    let api = Router::new()
        .route("/accounts", get(list_accounts).post(add_account))
        .route("/accounts/{id}", patch(change_account).delete(remove_account))
        .route("/accounts/{id}/secrets", get(secrets))
        .route("/accounts/{id}/books", get(books))
        .route("/accounts/{id}/books-wait", get(books_wait))
        .route("/positions/refresh", post(refresh_positions))
        .route("/accounts/{id}/login", post(login))
        .route("/send", post(send))
        .route("/orders", get(orders))
        .route("/refresh", post(refresh))
        .route("/cancel", post(cancel))
        .route("/basket/send", post(basket_send))
        .route("/basket/retry-stops", post(retry_stops))
        .route("/alerts", get(alerts))
        .route("/live", post(set_live))
        .route("/margin-use", post(set_margin_use))
        .with_state(engine.clone())
        .merge(Router::new()
            .route("/snapshot", get(snapshot))
            .route("/preview", post(preview))
            .route("/basket/preview", post(basket_preview))
            .route("/modify", post(modify))
            .with_state((engine, ins.clone())))
        .merge(Router::new()
            .route("/instruments", get(instrument_search))
            .route("/instruments/status", get(instrument_status))
            .route("/instruments/refresh", post(instrument_refresh))
            .route("/instruments/{id}", get(instrument_get))
            .with_state(ins.clone()))
        .layer(middleware::from_fn_with_state(digest, auth))
        .layer(middleware::from_fn(time_it));
    let password: Arc<str> = token.clone().into();
    let api = api.merge(Router::new().route("/whoami", get(whoami)).with_state(password));
    let app = Router::new().nest("/api", api).fallback_service(ServeDir::new(env("STATIC_DIR", "../frontend/dist")));
    tracing::info!("listening on http://{bind}  live trading: {live}");
    axum::serve(listener, app).await?;
    drop(lock);
    Ok(())
}
