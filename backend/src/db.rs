//! SQLite storage. Secrets (proxy URL, API keys, sessions) are AES-256-GCM encrypted.
use aes_gcm::{aead::{Aead, KeyInit}, Aes256Gcm, Nonce};
use crate::{book::Book, broker::BrokerOrder, writer::Writer};
use anyhow::{anyhow, bail, Result};
use rusqlite::{params, Connection, Row};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeSet, HashMap, HashSet}, sync::{atomic::{AtomicU32, Ordering}, Arc, Mutex}, time::Duration};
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
    /// "" single order, "ENTRY" basket sell, "SL" its protective buy, "TGT" its target buy.
    pub role: String,
    pub parent_tag: String,
    /// JSON stop-loss rule, on ENTRY rows.
    pub sl_rule: String,
    /// On ENTRY rows: quantity the user closed at the broker, outside this app.
    pub outside: i64,
}

/// Indian Standard Time date; broker sessions are valid for one trading day.
pub fn today() -> String {
    let ist = chrono::FixedOffset::east_opt(19_800).unwrap();
    chrono::Utc::now().with_timezone(&ist).format("%Y-%m-%d").to_string()
}

pub const FINAL: [&str; 3] = ["COMPLETE", "REJECTED", "CANCELLED"];

/// When each order last changed, both ways round: by order, and in counter order.
#[derive(Default)]
struct Touched {
    at: HashMap<i64, u64>,
    order: BTreeSet<(u64, i64)>,
}

fn mark_changed(revs: &watch::Sender<Revs>, touched: &Mutex<Touched>, ids: &[i64]) {
    if ids.is_empty() { return; }
    revs.send_modify(|r| {
        r.orders += 1;
        let mut touched = touched.lock().unwrap_or_else(|e| e.into_inner());
        for &id in ids {
            if let Some(before) = touched.at.insert(id, r.orders) { touched.order.remove(&(before, id)); }
            touched.order.insert((r.orders, id));
        }
    });
}

/// The ids a job touched, with their rows as they are now.
fn changed_rows(conn: &Connection, work: impl FnOnce(&Connection) -> Result<Vec<i64>>) -> Result<(Vec<i64>, Vec<OrderRow>)> {
    let ids = work(conn)?;
    let mut stmt = conn.prepare_cached("SELECT * FROM orders WHERE id=?")?;
    let rows = ids.iter().map(|id| stmt.query_row([id], order_row)).collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((ids, rows))
}

pub struct Db {
    /// All writing goes through one thread, which saves whatever is waiting in one go.
    writer: Writer,
    /// Reads have a connection of their own, so they do not wait behind writes. None for a database in memory,
    /// which only the writer can see.
    reader: Option<Mutex<Connection>>,
    /// Today's orders, from which every decision is read.
    book: Arc<Book>,
    cipher: Aes256Gcm,
    revs: Arc<watch::Sender<Revs>>,
    /// The orders counter at which each order last changed, so only those are sent again.
    touched: Arc<Mutex<Touched>>,
    /// First counter of this run; a browser holding an older one needs everything.
    first_rev: u64,
    /// Held while an account is read, changed and written back, so two autosaves cannot undo each other.
    editing: Mutex<()>,
    /// The accounts, deciphered once. Dropped by whatever changes them; the number says if one did meanwhile.
    known: Mutex<(u64, Option<Arc<Vec<Account>>>)>,
    /// The margin setting; 0 until it has been read.
    percent: AtomicU32,
    /// The Parquet copy of the accounts; none for a database in memory.
    copy: Option<std::path::PathBuf>,
    copying: Mutex<()>,
    restore_failed: std::sync::atomic::AtomicBool,
}

impl Db {
    pub fn open(path: &str, key: &[u8]) -> Result<Self> {
        let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| anyhow!("MASTER_KEY must be 32 bytes (64 hex characters)"))?;
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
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
             -- Orders not sent as part of a basket, and how much of each fill has been taken into account.
             CREATE TABLE IF NOT EXISTS outside_fills(day TEXT, account_id INTEGER, order_id TEXT, filled INTEGER,
               PRIMARY KEY(day, account_id, order_id));
             CREATE INDEX IF NOT EXISTS orders_by_day ON orders(created);
             CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             -- A crash mid-send leaves the outcome unknown. Never assume it failed.
             UPDATE orders SET status='UNKNOWN', message='Server restarted while sending. Check broker.' WHERE status='SENDING';",
        )?;
        // Columns added after the first version; "duplicate column" means already there.
        for column in ["instrument_id TEXT NOT NULL DEFAULT ''", "display TEXT NOT NULL DEFAULT ''", "qty_per_lot INTEGER NOT NULL DEFAULT 1",
            "role TEXT NOT NULL DEFAULT ''", "parent_tag TEXT NOT NULL DEFAULT ''", "sl_rule TEXT NOT NULL DEFAULT ''", "outside INTEGER NOT NULL DEFAULT 0"] {
            if let Err(e) = conn.execute(&format!("ALTER TABLE orders ADD COLUMN {column}"), []) {
                if !e.to_string().contains("duplicate column") { return Err(e.into()); }
            }
        }
        // Starting from the clock means a restarted server never repeats a counter a browser already has.
        let start = chrono::Utc::now().timestamp_millis() as u64;
        let revs = Arc::new(watch::Sender::new(Revs { orders: start, accounts: start, positions: start, books: start }));
        let copy = (path != ":memory:").then(|| std::path::Path::new(path).with_file_name("accounts.parquet"));
        let writer = Writer::start(conn)?;
        let reader = match path {
            ":memory:" => None,
            path => {
                let conn = Connection::open(path)?;
                conn.busy_timeout(Duration::from_secs(5))?;
                conn.execute_batch("PRAGMA query_only=ON")?;
                Some(Mutex::new(conn))
            }
        };
        let db = Self { writer, reader, book: Default::default(), cipher, revs, editing: Default::default(), touched: Default::default(), first_rev: start,
            copy, copying: Default::default(), restore_failed: Default::default(),
            known: Default::default(), percent: AtomicU32::new(0) };
        let rows = db.read(|conn| {
            let mut stmt = conn.prepare("SELECT * FROM orders WHERE created >= ?1 AND created < ?1 || '~'")?;
            let rows = stmt.query_map([today()], order_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        db.book.load(rows);
        if let Err(e) = db.restore_accounts() {
            db.restore_failed.store(true, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!("accounts were not read back from the Parquet file: {e:#}");
        }
        db.copy_accounts();
        Ok(db)
    }

    /// Reads the accounts back from the Parquet file, only into a database that has none.
    fn restore_accounts(&self) -> Result<()> {
        let Some(path) = self.copy.as_ref().filter(|p| p.exists()) else { return Ok(()) };
        let empty: bool = self.read(|conn| Ok(conn.query_row("SELECT NOT EXISTS(SELECT 1 FROM accounts)", [], |r| r.get(0))?))?;
        if !empty { return Ok(()); }
        let rows = crate::store::read(path)?;
        // Made with another MASTER_KEY they could never be opened, and would break the account list.
        for a in &rows { self.unseal(&a.creds)?; self.unseal(&a.proxy_url)?; }
        let count = rows.len();
        // All of them or none.
        self.writer.write(true, move |conn| {
            for a in &rows {
                conn.execute("INSERT INTO accounts(id,name,broker,client_id,multiplier,enabled,static_ip,family_group,proxy_url,creds) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    params![a.id, a.name, a.broker, a.client_id, a.multiplier, a.enabled, a.static_ip, a.family_group, a.proxy_url, a.creds])?;
            }
            Ok(())
        })?;
        self.forget_accounts();
        if count > 0 { tracing::info!("{count} accounts read back from {}", path.display()); }
        Ok(())
    }

    /// Rewrites the Parquet file. A failure is logged and does not undo the change in the database.
    fn copy_accounts(&self) {
        let Some(path) = &self.copy else { return };
        let _one = self.copying.lock().unwrap();
        let rows = self.read(|conn| {
            let mut stmt = conn.prepare("SELECT id,name,broker,client_id,multiplier,enabled,static_ip,family_group,proxy_url,creds FROM accounts ORDER BY id")?;
            let rows = stmt.query_map([], |r| Ok(crate::store::Saved { id: r.get(0)?, name: r.get(1)?, broker: r.get(2)?, client_id: r.get(3)?,
                multiplier: r.get(4)?, enabled: r.get(5)?, static_ip: r.get(6)?, family_group: r.get(7)?, proxy_url: r.get(8)?, creds: r.get(9)? }))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        });
        // A database that failed to restore must not overwrite the good file with nothing.
        // The file may be the only copy of the keys: while it cannot be read back, it is never written over.
        if self.restore_failed.load(std::sync::atomic::Ordering::Relaxed) { return; }
        let result = rows.and_then(|rows| crate::store::write(path, &rows));
        if let Err(e) = result { tracing::error!("could not write the Parquet copy of the accounts: {e:#}"); }
    }

    fn read<T: Send + 'static>(&self, work: impl FnOnce(&Connection) -> Result<T> + Send + 'static) -> Result<T> {
        match &self.reader {
            Some(reader) => work(&reader.lock().unwrap_or_else(|e| e.into_inner())),
            None => self.writer.write(false, work),
        }
    }

    /// A change that can be read again from the broker if the power fails just after it.
    fn write<T: Send + 'static>(&self, work: impl FnOnce(&Connection) -> Result<T> + Send + 'static) -> Result<T> { self.writer.write(false, work) }

    /// Changes orders: `work` returns the ids it touched; their new rows reach the memory copy once committed.
    fn change(&self, durable: bool, work: impl FnOnce(&Connection) -> Result<Vec<i64>> + Send + 'static) -> Result<Vec<i64>> {
        Ok(self.writer.write_then(durable, move |conn| changed_rows(conn, work), self.publish())?.0)
    }

    /// As `change`, awaited: for the saves on the way of an order.
    async fn change_later(&self, durable: bool, work: impl FnOnce(&Connection) -> Result<Vec<i64>> + Send + 'static) -> Result<Vec<i64>> {
        Ok(self.writer.write_later(durable, move |conn| changed_rows(conn, work), self.publish()).await?.0)
    }

    /// Looks at today's orders in place. `work` must not write.
    pub fn scan<T>(&self, work: impl FnOnce(&mut dyn Iterator<Item = &OrderRow>) -> T) -> T { self.book.scan(work) }

    /// Today's orders of these accounts, newest first.
    pub fn orders_of(&self, accounts: &HashSet<i64>) -> Vec<OrderRow> { self.book.of(accounts) }

    pub fn orders_for(&self, account_id: i64) -> Vec<OrderRow> { self.book.of(&HashSet::from([account_id])) }

    /// Accounts whose orders changed since this was last asked.
    pub fn take_changed_accounts(&self) -> HashSet<i64> { self.book.take_changed() }

    pub fn revisions(&self) -> watch::Receiver<Revs> {
        self.revs.subscribe()
    }

    /// What is done on the writer's thread once a change to orders is committed.
    fn publish(&self) -> impl FnOnce(&(Vec<i64>, Vec<OrderRow>)) + Send + 'static {
        let (book, revs, touched) = (self.book.clone(), self.revs.clone(), self.touched.clone());
        move |(ids, rows)| { book.put(rows); mark_changed(&revs, &touched, ids); }
    }

    /// Which orders to send to a browser that has counter `seen`. None means all of them.
    pub fn changed_since(&self, seen: Option<u64>) -> Option<HashSet<i64>> {
        let now = self.revs.borrow().orders;
        let seen = seen.filter(|s| (self.first_rev..=now).contains(s))?;
        Some(self.touched.lock().unwrap().order.range((seen + 1, i64::MIN)..).map(|&(_, id)| id).collect())
    }
    /// Margin figures are shown with the accounts.
    pub fn funds_changed(&self) { self.accounts_changed(); }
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

    pub fn accounts(&self) -> Result<Vec<Account>> { Ok(self.accounts_shared()?.to_vec()) }

    /// The same without copying them, for those who only look.
    pub fn accounts_shared(&self) -> Result<Arc<Vec<Account>>> {
        let before = {
            let known = self.known.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(all) = &known.1 { return Ok(all.clone()); }
            known.0
        };
        let all = Arc::new(self.load_accounts()?);
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        if known.0 == before { known.1 = Some(all.clone()); } // not if they were changed while being read
        Ok(all)
    }

    fn forget_accounts(&self) {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        *known = (known.0 + 1, None);
    }

    fn load_accounts(&self) -> Result<Vec<Account>> {
        let rows = self.read(|conn| {
            let mut stmt = conn.prepare_cached("SELECT id,name,broker,client_id,multiplier,enabled,static_ip,family_group,proxy_url,creds,session,session_day FROM accounts ORDER BY id")?;
            let rows = stmt.query_map([], |r| {
                Ok((Account {
                    id: r.get(0)?, name: r.get(1)?, broker: r.get(2)?, client_id: r.get(3)?,
                    multiplier: r.get(4)?, enabled: r.get(5)?, static_ip: r.get(6)?, family_group: r.get(7)?,
                    proxy_url: String::new(), creds: Creds::default(), session: String::new(), session_day: r.get(11)?,
                }, r.get::<_, String>(8)?, r.get::<_, String>(9)?, r.get::<_, String>(10)?))
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        // Deciphered after the database is let go.
        let mut out = Vec::new();
        for (mut a, proxy, creds, session) in rows {
            a.proxy_url = self.unseal(&proxy)?;
            a.creds = serde_json::from_str(&self.unseal(&creds)?)?;
            a.session = self.unseal(&session)?;
            out.push(a);
        }
        Ok(out)
    }

    pub fn account(&self, id: i64) -> Result<Account> {
        self.accounts_shared()?.iter().find(|a| a.id == id).cloned().ok_or_else(|| anyhow!("account {id} not found"))
    }

    pub fn add_account(&self, a: &Account) -> Result<i64> {
        let _one = self.editing.lock().unwrap();
        let existing = self.accounts()?;
        check_login_rule(&existing, a)?;
        let proxy = self.seal(&a.proxy_url)?;
        let creds = self.seal(&serde_json::to_string(&a.creds)?)?;
        let a = a.clone();
        let id = self.writer.write(true, move |conn| {
            conn.execute(
                "INSERT INTO accounts(name,broker,client_id,multiplier,enabled,static_ip,family_group,proxy_url,creds) VALUES(?,?,?,?,?,?,?,?,?)",
                params![a.name, a.broker, a.client_id, a.multiplier, a.enabled, a.static_ip, a.family_group, proxy, creds],
            )?;
            Ok(conn.last_insert_rowid())
        })?;
        self.forget_accounts();
        self.copy_accounts();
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
        self.writer.write(true, move |conn| {
            conn.execute(
                "UPDATE accounts SET name=?,broker=?,client_id=?,multiplier=?,enabled=?,static_ip=?,family_group=?,proxy_url=?,creds=?,session=?,session_day=? WHERE id=?",
                params![new.name, new.broker, new.client_id, new.multiplier, new.enabled, new.static_ip, new.family_group, proxy, creds, session, new.session_day, id],
            ).map_err(|e| if e.to_string().contains("UNIQUE") { anyhow!("this broker and client id is already saved") } else { e.into() })?;
            Ok(())
        })?;
        self.forget_accounts();
        self.copy_accounts();
        self.accounts_changed();
        Ok(())
    }

pub fn has_unfinished(&self, account_id: i64) -> Result<bool> {
        Ok(self.book.any_of(account_id, |o| !FINAL.contains(&o.status.as_str())))
    }

    pub fn delete_account(&self, id: i64) -> Result<()> {
        if self.has_unfinished(id)? {
            bail!("this account has unfinished orders; cancel them before deleting it");
        }
        self.writer.write(true, move |conn| Ok(conn.execute("DELETE FROM accounts WHERE id=?", params![id])?))?;
        self.forget_accounts();
        self.copy_accounts();
        self.accounts_changed();
        Ok(())
    }

    pub fn set_session(&self, id: i64, token: &str) -> Result<()> {
        let sealed = self.seal(token)?;
        self.write(move |conn| Ok(conn.execute("UPDATE accounts SET session=?, session_day=? WHERE id=?", params![sealed, today(), id])?))?;
        self.forget_accounts();
        self.accounts_changed();
        Ok(())
    }

    /// Records many orders in one transaction: one disk sync instead of one per order.
    pub async fn insert_orders<'a>(&self, orders: impl Iterator<Item = &'a mut OrderRow>) -> Result<()> {
        let mut rows: Vec<&mut OrderRow> = orders.collect();
        if rows.is_empty() { return Ok(()); }
        let record: Vec<OrderRow> = rows.iter().map(|o| (**o).clone()).collect();
        // Durable: an order's record is on the disk before the order is sent.
        let ids = self.change_later(true, move |conn| {
            let mut insert = conn.prepare_cached(
                "INSERT INTO orders(batch,account_id,account,tag,broker_order_id,exchange,symbol,token,side,product,order_type,quantity,price,trigger_price,status,filled,avg_price,message,latency_ms,created,instrument_id,display,qty_per_lot,role,parent_tag,sl_rule)
                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?;
            record.iter().map(|o| Ok(insert.insert(params![o.batch, o.account_id, o.account, o.tag, o.broker_order_id, o.exchange, o.symbol, o.token, o.side, o.product,
                o.order_type, o.quantity, o.price, o.trigger_price, o.status, o.filled, o.avg_price, o.message, o.latency_ms, o.created,
                o.instrument_id, o.display, o.qty_per_lot, o.role, o.parent_tag, o.sl_rule])?)).collect::<Result<Vec<i64>>>()
        }).await?;
        for (row, id) in rows.iter_mut().zip(&ids) { row.id = *id; }
        Ok(())
    }

    /// Records the broker's reply to a send. A live update may already have moved the status on.
    pub async fn save_sent(&self, o: &OrderRow) -> Result<()> {
        let o = o.clone();
        let id = o.id;
        self.change_later(false, move |conn| { conn.prepare_cached(
            "UPDATE orders SET broker_order_id=CASE WHEN ?1='' THEN broker_order_id ELSE ?1 END, latency_ms=?2,
               message=CASE WHEN status='SENDING' THEN ?3 ELSE message END,
               status=CASE WHEN status='SENDING' THEN ?4 ELSE status END WHERE id=?5")?
            .execute(params![o.broker_order_id, o.latency_ms, o.message, o.status, o.id])?; Ok(vec![id]) }).await?;
        Ok(())
    }

    /// Applies what the broker says. Finished orders stay finished and fills never go down,
    /// so an old poll arriving after a newer live update changes nothing. True if anything changed.
    pub async fn apply(&self, account_id: i64, u: &BrokerOrder) -> Result<bool> {
        let u = u.clone();
        let ids = self.change_later(false, move |conn| {
            let mut update = conn.prepare_cached(
            "UPDATE orders SET broker_order_id=?1, filled=MAX(filled,?3),
               status=CASE WHEN status IN ('COMPLETE','REJECTED','CANCELLED') THEN status ELSE ?2 END,
               message=CASE WHEN status IN ('COMPLETE','REJECTED','CANCELLED') THEN message ELSE ?5 END,
               avg_price=CASE WHEN ?4>0 AND ?3>=filled THEN ?4 ELSE avg_price END
             WHERE account_id=?6 AND (tag=?7 OR broker_order_id=?1)
               AND (filled<?3 OR (status NOT IN ('COMPLETE','REJECTED','CANCELLED') AND (status<>?2 OR broker_order_id<>?1 OR message<>?5)))
             RETURNING id",
        )?;
            let ids = update.query_map(params![u.order_id, u.status, u.filled, u.avg_price, u.message, account_id, u.tag], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<i64>>>()?;
            Ok(ids)
        }).await?;
        Ok(!ids.is_empty())
    }

pub fn orders_by_id(&self, ids: &[i64]) -> Result<Vec<OrderRow>> {
        Ok(self.book.by_ids(ids))
    }

    pub fn set_prices(&self, id: i64, price: f64, trigger: f64) -> Result<()> {
        self.change(false, move |conn| { conn.prepare_cached("UPDATE orders SET price=?, trigger_price=? WHERE id=?")?.execute(params![price, trigger, id])?; Ok(vec![id]) })?;
        Ok(())
    }

    /// A stop-loss the guard has turned into a market order: it has no limit price any more.
    pub fn changed_to_market(&self, id: i64) -> Result<()> {
        self.change(false, move |conn| { conn.prepare_cached("UPDATE orders SET order_type='MARKET', price=0 WHERE id=?")?.execute(params![id])?; Ok(vec![id]) })?;
        Ok(())
    }

    pub fn set_quantity(&self, id: i64, quantity: i64) -> Result<()> {
        self.change(false, move |conn| { conn.prepare_cached("UPDATE orders SET quantity=? WHERE id=?")?.execute(params![quantity, id])?; Ok(vec![id]) })?;
        Ok(())
    }

    pub fn add_outside(&self, id: i64, quantity: i64) -> Result<()> {
        self.change(false, move |conn| { conn.prepare_cached("UPDATE orders SET outside=outside+? WHERE id=?")?.execute(params![quantity, id])?; Ok(vec![id]) })?;
        Ok(())
    }

    /// True if this order is one of our basket orders (entry, stop-loss or target).
pub fn is_basket_order(&self, account_id: i64, order_id: &str, tag: &str) -> Result<bool> {
        Ok(self.book.any_of(account_id, |o| !o.role.is_empty() && (o.broker_order_id == order_id || (!tag.is_empty() && o.tag == tag))))
    }

    /// True if the app has any record of an order with this tag.
pub fn knows_tag(&self, account_id: i64, tag: &str) -> Result<bool> {
        Ok(self.book.any_of(account_id, |o| o.tag == tag))
    }

    /// Records an outside order's total fill and returns how much of it is new. The same message twice gives 0.
    pub fn new_outside_fill(&self, account_id: i64, order_id: &str, filled: i64) -> Result<i64> {
        let order_id = order_id.to_string();
        // Looked up and recorded as one job, so two messages cannot both find it new.
        self.write(move |conn| {
            let before: i64 = conn.query_row("SELECT filled FROM outside_fills WHERE day=?1 AND account_id=?2 AND order_id=?3",
                params![today(), account_id, order_id], |r| r.get(0)).unwrap_or(0);
            if filled <= before { return Ok(0); }
            conn.execute("INSERT OR REPLACE INTO outside_fills(day,account_id,order_id,filled) VALUES(?,?,?,?)", params![today(), account_id, order_id, filled])?;
            Ok(filled - before)
        })
    }

    /// Percent of free margin new orders may use. 95 unless changed on screen.
    pub fn margin_use(&self) -> u32 {
        match self.percent.load(Ordering::Relaxed) {
            0 => {
                let read = self.setting("margin_use").and_then(|v| v.parse().ok()).filter(|v| (50..=100).contains(v)).unwrap_or(95);
                let _ = self.percent.compare_exchange(0, read, Ordering::Relaxed, Ordering::Relaxed);
                read
            }
            kept => kept,
        }
    }

    fn setting(&self, key: &'static str) -> Option<String> {
        self.read(move |conn| Ok(conn.query_row("SELECT value FROM settings WHERE key=?", params![key], |r| r.get::<_, String>(0))?)).ok()
    }

    pub fn set_margin_use(&self, percent: u32) -> Result<()> {
        if !(50..=100).contains(&percent) { bail!("margin use must be between 50 and 100 percent"); }
        self.writer.write(true, move |conn| Ok(conn.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('margin_use',?)", params![percent.to_string()])?))?;
        self.percent.store(percent, Ordering::Relaxed);
        self.accounts_changed();
        Ok(())
    }

    /// The saved live-trading switch; none until it is first used.
    pub fn live_switch(&self) -> Option<bool> {
        self.setting("live").map(|v| v == "on")
    }

    pub fn set_live_switch(&self, on: bool) -> Result<()> {
        self.writer.write(true, move |conn| Ok(conn.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('live',?)", params![if on { "on" } else { "off" }])?))?;
        self.accounts_changed(); // the screen is told at once
        Ok(())
    }

    /// Makes the screen read the alerts again.
    pub fn touch(&self, id: i64) { mark_changed(&self.revs, &self.touched, &[id]); }

    /// Today's stop-losses and targets.
pub fn exit_orders(&self) -> Result<Vec<OrderRow>> {
        Ok(self.book.scan(|rows| rows.filter(|o| o.role == "SL" || o.role == "TGT" || o.outside > 0).cloned().collect()))
    }

    pub fn set_message(&self, id: i64, message: &str) -> Result<()> {
        let message = message.to_string();
        self.change(false, move |conn| {
            let changed = conn.prepare_cached("UPDATE orders SET message=?1 WHERE id=?2 AND message<>?1")?.execute(params![message, id])?;
            Ok(if changed > 0 { vec![id] } else { Vec::new() })
        })?;
        Ok(())
    }

    /// Today's orders, newest first.
pub fn orders(&self) -> Result<Vec<OrderRow>> {
        Ok(self.book.all())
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
        role: r.get(24)?, parent_tag: r.get(25)?, sl_rule: r.get(26)?, outside: r.get(27)?,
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
/// but cannot trade (the broker calls refuse it). A proxy without its static IP is a mistake and is refused.
pub fn check_login_rule(existing: &[Account], new: &Account) -> Result<()> {
    if new.broker == "fake" || (new.proxy_url.is_empty() && new.static_ip.is_empty()) {
        return Ok(());
    }
    check_ip_rule(existing, new)
}

/// Whether this client's settings allow trading: a valid static IP. With no proxy the IP must also be this
/// server's own, which the broker connection checks.
pub fn can_trade(a: &Account) -> bool {
    a.broker == "fake" || a.static_ip.parse::<std::net::IpAddr>().is_ok()
}

/// One static IP belongs to one client, unless the clients are one declared family group.
/// The fake broker is exempt because it sends nothing.
pub fn check_ip_rule(existing: &[Account], new: &Account) -> Result<()> {
    if new.broker == "fake" {
        return Ok(());
    }
    if new.static_ip.parse::<std::net::IpAddr>().is_err() {
        bail!("Real broker accounts need a valid static IP (this server's own, or that of the proxy)");
    }
    for other in existing.iter().filter(|o| o.broker != "fake") {
        let same_ip = other.static_ip == new.static_ip || (!new.proxy_url.is_empty() && other.proxy_url == new.proxy_url);
        let same_family = !new.family_group.is_empty() && new.family_group == other.family_group;
        if same_ip && !same_family {
            bail!("Static IP or proxy is already used by '{}'. Only one family group may share it.", other.name);
        }
    }
    Ok(())
}

#[cfg(test)]
impl Db {
    /// Today's orders as the database has them, for comparing with the copy in memory.
    pub fn orders_on_disk(&self) -> Vec<OrderRow> {
        self.read(|conn| {
            let mut stmt = conn.prepare("SELECT * FROM orders WHERE created >= ?1 AND created < ?1 || '~' ORDER BY id DESC")?;
            let rows = stmt.query_map([today()], order_row)?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        }).unwrap()
    }
}
