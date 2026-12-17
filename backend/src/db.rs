//! SQLite storage. Secrets (proxy URL, API keys, sessions) are AES-256-GCM encrypted.
use aes_gcm::{aead::{Aead, KeyInit}, Aes256Gcm, Nonce};
use crate::broker::BrokerOrder;
use anyhow::{anyhow, bail, Result};
use rusqlite::{params, Connection, Row};
use serde::{Deserialize, Serialize};
use std::{collections::{HashMap, HashSet}, sync::Mutex};
use tokio::sync::watch;

/// One counter per section of the screen. A browser asks for what changed since the counters it has.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Revs {
    pub orders: u64,
    pub accounts: u64,
    pub positions: u64,
    /// Bumped on every order update from a broker, so the Broker books screen reloads at once.
    pub books: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Creds {
    #[serde(default)] pub api_key: String,
    #[serde(default)] pub api_secret: String, // Zerodha
    #[serde(default)] pub pin: String,        // Angel One
    #[serde(default)] pub totp_secret: String, // Angel One: base32 key behind the authenticator QR code
    #[serde(default)] pub fake_funds: f64,    // fake broker only
}

#[derive(Clone, Debug)]
pub struct Account {
    pub id: i64,
    pub name: String,
    pub broker: String,
    pub client_id: String,
    pub multiplier: f64,
    pub enabled: bool,
    pub static_ip: String,
    pub family_group: String,
    pub proxy_url: String,
    pub creds: Creds,
    pub session: String,
    pub session_day: String,
}

impl Account {
    /// Angel One keeps "jwt|feedToken" in the session; every other broker keeps one token.
    pub fn jwt(&self) -> &str { self.session.split('|').next().unwrap_or("") }
    pub fn feed_token(&self) -> &str { self.session.split_once('|').map_or("", |(_, f)| f) }

    pub fn logged_in(&self) -> bool {
        !self.session.is_empty() && self.session_day == today()
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct OrderRow {
    pub id: i64,
    pub batch: String,
    pub account_id: i64,
    pub account: String,
    pub tag: String,
    pub broker_order_id: String,
    pub exchange: String,
    pub symbol: String,
    pub token: String,
    pub side: String,
    pub product: String,
    pub order_type: String,
    pub quantity: i64,
    pub price: f64,
    pub trigger_price: f64,
    pub status: String,
    pub filled: i64,
    pub avg_price: f64,
    pub message: String,
    pub latency_ms: i64,
    pub created: String,
    pub instrument_id: String,
    pub display: String,
    /// Broker quantity that equals one lot; quantity / qty_per_lot = lots.
    pub qty_per_lot: i64,
    /// "" single order, "ENTRY" basket sell, "SL" its protective buy.
    pub role: String,
    pub parent_tag: String,
    /// JSON stop-loss rule, on ENTRY rows.
    pub sl_rule: String,
}

/// Indian Standard Time date; broker sessions are valid for one trading day.
pub fn today() -> String {
    let ist = chrono::FixedOffset::east_opt(19_800).unwrap();
    chrono::Utc::now().with_timezone(&ist).format("%Y-%m-%d").to_string()
}

pub const FINAL: [&str; 3] = ["COMPLETE", "REJECTED", "CANCELLED"];

pub struct Db {
    conn: Mutex<Connection>,
    cipher: Aes256Gcm,
    revs: watch::Sender<Revs>,
    /// The orders counter at which each order last changed, so only those are sent again.
    touched: Mutex<HashMap<i64, u64>>,
    /// First counter of this run; a browser holding an older one needs everything.
    first_rev: u64,
    /// Held while an account is read, changed and written back, so two autosaves cannot undo each other.
    editing: Mutex<()>,
}

impl Db {
    pub fn open(path: &str, key: &[u8]) -> Result<Self> {
        let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| anyhow!("MASTER_KEY must be 32 bytes (64 hex characters)"))?;
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             -- Status updates can be re-read from the broker, so they skip the disk sync.
             -- insert_orders turns it back on: the record of an order must survive a power cut.
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS accounts(
               id INTEGER PRIMARY KEY, name TEXT NOT NULL, broker TEXT NOT NULL, client_id TEXT NOT NULL,
               multiplier REAL NOT NULL, enabled INTEGER NOT NULL, static_ip TEXT NOT NULL,
               family_group TEXT NOT NULL, proxy_url TEXT NOT NULL, creds TEXT NOT NULL,
               session TEXT NOT NULL DEFAULT '', session_day TEXT NOT NULL DEFAULT '',
               UNIQUE(broker, client_id));
             CREATE TABLE IF NOT EXISTS orders(
               id INTEGER PRIMARY KEY, batch TEXT, account_id INTEGER, account TEXT, tag TEXT UNIQUE,
               broker_order_id TEXT, exchange TEXT, symbol TEXT, token TEXT, side TEXT, product TEXT,
               order_type TEXT, quantity INTEGER, price REAL, trigger_price REAL, status TEXT,
               filled INTEGER, avg_price REAL, message TEXT, latency_ms INTEGER, created TEXT);
             CREATE INDEX IF NOT EXISTS orders_by_account ON orders(account_id, tag);
             CREATE INDEX IF NOT EXISTS orders_by_broker_id ON orders(account_id, broker_order_id);
             -- A crash mid-send leaves the outcome unknown. Never assume it failed.
             UPDATE orders SET status='UNKNOWN', message='Server restarted while sending. Check broker.' WHERE status='SENDING';",
        )?;
        // Columns added after the first version; "duplicate column" means already there.
        for column in ["instrument_id TEXT NOT NULL DEFAULT ''", "display TEXT NOT NULL DEFAULT ''", "qty_per_lot INTEGER NOT NULL DEFAULT 1",
            "role TEXT NOT NULL DEFAULT ''", "parent_tag TEXT NOT NULL DEFAULT ''", "sl_rule TEXT NOT NULL DEFAULT ''"] {
            if let Err(e) = conn.execute(&format!("ALTER TABLE orders ADD COLUMN {column}"), []) {
                if !e.to_string().contains("duplicate column") { return Err(e.into()); }
            }
        }
        // Starting from the clock means a restarted server never repeats a counter a browser already has.
        let start = chrono::Utc::now().timestamp_millis() as u64;
        let revs = watch::Sender::new(Revs { orders: start, accounts: start, positions: start, books: start });
        Ok(Self { conn: Mutex::new(conn), cipher, revs, editing: Default::default(), touched: Default::default(), first_rev: start })
    }

    pub fn revisions(&self) -> watch::Receiver<Revs> {
        self.revs.subscribe()
    }

    fn orders_changed(&self, ids: &[i64]) {
        if ids.is_empty() { return; }
        self.revs.send_modify(|r| {
            r.orders += 1;
            self.touched.lock().unwrap().extend(ids.iter().map(|id| (*id, r.orders)));
        });
    }

    /// Which orders to send to a browser that has counter `seen`. None means all of them.
    pub fn changed_since(&self, seen: Option<u64>) -> Option<HashSet<i64>> {
        let now = self.revs.borrow().orders;
        let seen = seen.filter(|s| (self.first_rev..=now).contains(s))?;
        Some(self.touched.lock().unwrap().iter().filter(|(_, rev)| **rev > seen).map(|(id, _)| *id).collect())
    }
    fn accounts_changed(&self) { self.revs.send_modify(|r| r.accounts += 1); }
    pub fn positions_changed(&self) { self.revs.send_modify(|r| r.positions += 1); }
    pub fn books_changed(&self) { self.revs.send_modify(|r| r.books += 1); }

    fn seal(&self, plain: &str) -> Result<String> {
        if plain.is_empty() {
            return Ok(String::new());
        }
        let nonce: [u8; 12] = rand::random();
        let sealed = self.cipher.encrypt(Nonce::from_slice(&nonce), plain.as_bytes()).map_err(|_| anyhow!("encrypt failed"))?;
        Ok(hex::encode([nonce.to_vec(), sealed].concat()))
    }

    fn unseal(&self, stored: &str) -> Result<String> {
        if stored.is_empty() {
            return Ok(String::new());
        }
        let raw = hex::decode(stored)?;
        if raw.len() < 12 {
            bail!("corrupt secret");
        }
        let plain = self.cipher.decrypt(Nonce::from_slice(&raw[..12]), &raw[12..])
            .map_err(|_| anyhow!("cannot decrypt: wrong MASTER_KEY?"))?;
        Ok(String::from_utf8(plain)?)
    }

    pub fn accounts(&self) -> Result<Vec<Account>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id,name,broker,client_id,multiplier,enabled,static_ip,family_group,proxy_url,creds,session,session_day FROM accounts ORDER BY id")?;
        let rows = stmt.query_map([], |r| {
            Ok((Account {
                id: r.get(0)?, name: r.get(1)?, broker: r.get(2)?, client_id: r.get(3)?,
                multiplier: r.get(4)?, enabled: r.get(5)?, static_ip: r.get(6)?, family_group: r.get(7)?,
                proxy_url: String::new(), creds: Creds::default(), session: String::new(), session_day: r.get(11)?,
            }, r.get::<_, String>(8)?, r.get::<_, String>(9)?, r.get::<_, String>(10)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (mut a, proxy, creds, session) = row?;
            a.proxy_url = self.unseal(&proxy)?;
            a.creds = serde_json::from_str(&self.unseal(&creds)?)?;
            a.session = self.unseal(&session)?;
            out.push(a);
        }
        Ok(out)
    }

    pub fn account(&self, id: i64) -> Result<Account> {
        self.accounts()?.into_iter().find(|a| a.id == id).ok_or_else(|| anyhow!("account {id} not found"))
    }

    pub fn add_account(&self, a: &Account) -> Result<i64> {
        let _one = self.editing.lock().unwrap();
        let existing = self.accounts()?;
        check_login_rule(&existing, a)?;
        let proxy = self.seal(&a.proxy_url)?;
        let creds = self.seal(&serde_json::to_string(&a.creds)?)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO accounts(name,broker,client_id,multiplier,enabled,static_ip,family_group,proxy_url,creds) VALUES(?,?,?,?,?,?,?,?,?)",
            params![a.name, a.broker, a.client_id, a.multiplier, a.enabled, a.static_ip, a.family_group, proxy, creds],
        )?;
        let id = conn.last_insert_rowid();
        drop(conn);
        self.accounts_changed();
        Ok(id)
    }

    /// Saves some fields of an account. The row may still be incomplete (no proxy yet);
    /// `check_ip_rule` is applied again at login, before it can be used.
    pub fn edit_account(&self, id: i64, change: impl FnOnce(&mut Account) -> Result<()>) -> Result<()> {
        let _one = self.editing.lock().unwrap();
        let accounts = self.accounts()?;
        let old = accounts.iter().find(|a| a.id == id).ok_or_else(|| anyhow!("account {id} not found"))?;
        let mut new = old.clone();
        change(&mut new)?;
        let identity_changed = new.broker != old.broker || new.client_id != old.client_id;
        if identity_changed && self.has_unfinished(id)? {
            bail!("broker and client id cannot change while this account has unfinished orders");
        }
        if identity_changed || new.creds.api_key != old.creds.api_key {
            new.session.clear();
            new.session_day.clear();
        }
        if new.proxy_url != old.proxy_url || new.static_ip != old.static_ip {
            new.session.clear(); // it was made from another IP; log in again through the proxy
            new.session_day.clear();
        }
        if new.proxy_url != old.proxy_url || new.static_ip != old.static_ip || new.broker != old.broker || new.family_group != old.family_group {
            let others: Vec<Account> = accounts.iter().filter(|a| a.id != id).cloned().collect();
            check_ip_conflict(&others, &new)?;
        }
        let proxy = self.seal(&new.proxy_url)?;
        let creds = self.seal(&serde_json::to_string(&new.creds)?)?;
        let session = self.seal(&new.session)?;
        self.conn.lock().unwrap().execute(
            "UPDATE accounts SET name=?,broker=?,client_id=?,multiplier=?,enabled=?,static_ip=?,family_group=?,proxy_url=?,creds=?,session=?,session_day=? WHERE id=?",
            params![new.name, new.broker, new.client_id, new.multiplier, new.enabled, new.static_ip, new.family_group, proxy, creds, session, new.session_day, id],
        ).map_err(|e| if e.to_string().contains("UNIQUE") { anyhow!("this broker and client id is already saved") } else { e.into() })?;
        self.accounts_changed();
        Ok(())
    }

    pub fn has_unfinished(&self, account_id: i64) -> Result<bool> {
        Ok(self.conn.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM orders WHERE account_id=? AND created LIKE ? AND status NOT IN ('COMPLETE','REJECTED','CANCELLED'))",
            params![account_id, format!("{}%", today())], |r| r.get(0))?)
    }

    pub fn delete_account(&self, id: i64) -> Result<()> {
        if self.has_unfinished(id)? {
            bail!("this account has unfinished orders; cancel them before deleting it");
        }
        self.conn.lock().unwrap().execute("DELETE FROM accounts WHERE id=?", params![id])?;
        self.accounts_changed();
        Ok(())
    }

    pub fn set_session(&self, id: i64, token: &str) -> Result<()> {
        let sealed = self.seal(token)?;
        self.conn.lock().unwrap().execute("UPDATE accounts SET session=?, session_day=? WHERE id=?", params![sealed, today(), id])?;
        self.accounts_changed();
        Ok(())
    }

    /// Records many orders in one transaction: one disk sync instead of one per order.
    pub fn insert_orders<'a>(&self, orders: impl Iterator<Item = &'a mut OrderRow>) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        conn.execute_batch("PRAGMA synchronous=FULL")?;
        let mut ids = Vec::new();
        let tx = conn.transaction()?;
        {
            let mut insert = tx.prepare_cached(
                "INSERT INTO orders(batch,account_id,account,tag,broker_order_id,exchange,symbol,token,side,product,order_type,quantity,price,trigger_price,status,filled,avg_price,message,latency_ms,created,instrument_id,display,qty_per_lot,role,parent_tag,sl_rule)
                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?;
            for o in orders {
                o.id = insert.insert(params![o.batch, o.account_id, o.account, o.tag, o.broker_order_id, o.exchange, o.symbol, o.token, o.side, o.product,
                    o.order_type, o.quantity, o.price, o.trigger_price, o.status, o.filled, o.avg_price, o.message, o.latency_ms, o.created,
                    o.instrument_id, o.display, o.qty_per_lot, o.role, o.parent_tag, o.sl_rule])?;
                ids.push(o.id);
            }
        }
        tx.commit()?;
        conn.execute_batch("PRAGMA synchronous=NORMAL")?;
        drop(conn);
        self.orders_changed(&ids);
        Ok(())
    }

    /// Records the broker's reply to a send. A live update may already have moved the status on.
    pub fn save_sent(&self, o: &OrderRow) -> Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE orders SET broker_order_id=CASE WHEN ?1='' THEN broker_order_id ELSE ?1 END, latency_ms=?2,
               message=CASE WHEN status='SENDING' THEN ?3 ELSE message END,
               status=CASE WHEN status='SENDING' THEN ?4 ELSE status END WHERE id=?5",
            params![o.broker_order_id, o.latency_ms, o.message, o.status, o.id],
        )?;
        self.orders_changed(&[o.id]);
        Ok(())
    }

    /// Applies what the broker says. Finished orders stay finished and fills never go down,
    /// so an old poll arriving after a newer live update changes nothing. True if anything changed.
    pub fn apply(&self, account_id: i64, u: &BrokerOrder) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let mut update = conn.prepare_cached(
            "UPDATE orders SET broker_order_id=?1, status=?2, filled=MAX(filled,?3),
               avg_price=CASE WHEN ?4>0 AND ?3>=filled THEN ?4 ELSE avg_price END, message=?5
             WHERE account_id=?6 AND (tag=?7 OR broker_order_id=?1)
               AND status NOT IN ('COMPLETE','REJECTED','CANCELLED')
               AND (status<>?2 OR filled<?3 OR broker_order_id<>?1 OR message<>?5)
             RETURNING id",
        )?;
        let ids = update.query_map(params![u.order_id, u.status, u.filled, u.avg_price, u.message, account_id, u.tag], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        self.orders_changed(&ids);
        Ok(!ids.is_empty())
    }

    pub fn set_prices(&self, id: i64, price: f64, trigger: f64) -> Result<()> {
        self.conn.lock().unwrap().execute("UPDATE orders SET price=?, trigger_price=? WHERE id=?", params![price, trigger, id])?;
        self.orders_changed(&[id]);
        Ok(())
    }

    pub fn set_message(&self, id: i64, message: &str) -> Result<()> {
        let changed = self.conn.lock().unwrap().execute("UPDATE orders SET message=?1 WHERE id=?2 AND message<>?1", params![message, id])?;
        if changed > 0 { self.orders_changed(&[id]); }
        Ok(())
    }

    /// Today's orders, newest first.
    pub fn orders(&self) -> Result<Vec<OrderRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT * FROM orders WHERE created LIKE ? ORDER BY id DESC")?;
        let rows = stmt.query_map([format!("{}%", today())], order_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

fn order_row(r: &Row) -> rusqlite::Result<OrderRow> {
    Ok(OrderRow {
        id: r.get(0)?, batch: r.get(1)?, account_id: r.get(2)?, account: r.get(3)?, tag: r.get(4)?,
        broker_order_id: r.get(5)?, exchange: r.get(6)?, symbol: r.get(7)?, token: r.get(8)?, side: r.get(9)?,
        product: r.get(10)?, order_type: r.get(11)?, quantity: r.get(12)?, price: r.get(13)?,
        trigger_price: r.get(14)?, status: r.get(15)?, filled: r.get(16)?, avg_price: r.get(17)?,
        message: r.get(18)?, latency_ms: r.get(19)?, created: r.get(20)?,
        instrument_id: r.get(21)?, display: r.get(22)?, qty_per_lot: r.get(23)?,
        role: r.get(24)?, parent_tag: r.get(25)?, sl_rule: r.get(26)?,
    })
}

/// A static IP or proxy already saved on another client may only be shared inside a family group.
pub fn check_ip_conflict(others: &[Account], new: &Account) -> Result<()> {
    if new.broker == "fake" {
        return Ok(());
    }
    for other in others.iter().filter(|o| o.broker != "fake") {
        let same_ip = (!new.static_ip.is_empty() && other.static_ip == new.static_ip)
            || (!new.proxy_url.is_empty() && other.proxy_url == new.proxy_url);
        if same_ip && (new.family_group.is_empty() || new.family_group != other.family_group) {
            bail!("Static IP or proxy is already used by '{}'. Set the same family group first if they are one family.", other.name);
        }
    }
    Ok(())
}

/// Saving a client and logging in: a real client with neither proxy nor static IP is allowed, since it can log in
/// but cannot trade (the broker calls refuse it). One with only one of the two is a mistake and is refused.
pub fn check_login_rule(existing: &[Account], new: &Account) -> Result<()> {
    if new.broker == "fake" || (new.proxy_url.is_empty() && new.static_ip.is_empty()) {
        return Ok(());
    }
    check_ip_rule(existing, new)
}

/// Whether this client may trade and read positions: it needs its own proxy and a valid static IP.
pub fn can_trade(a: &Account) -> bool {
    a.broker == "fake" || (!a.proxy_url.is_empty() && a.static_ip.parse::<std::net::IpAddr>().is_ok())
}

/// One static IP belongs to one client, unless the clients are one declared family group.
/// The fake broker is exempt because it sends nothing.
pub fn check_ip_rule(existing: &[Account], new: &Account) -> Result<()> {
    if new.broker == "fake" {
        return Ok(());
    }
    if new.proxy_url.is_empty() || new.static_ip.parse::<std::net::IpAddr>().is_err() {
        bail!("Real broker accounts need a proxy URL and a valid static IP");
    }
    for other in existing.iter().filter(|o| o.broker != "fake") {
        let same_ip = other.static_ip == new.static_ip || other.proxy_url == new.proxy_url;
        let same_family = !new.family_group.is_empty() && new.family_group == other.family_group;
        if same_ip && !same_family {
            bail!("Static IP or proxy is already used by '{}'. Only one family group may share it.", other.name);
        }
    }
    Ok(())
}
