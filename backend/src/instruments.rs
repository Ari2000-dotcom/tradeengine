//! Canonical instrument master built from the Zerodha and Angel One daily files.
//! Design notes: docs/INSTRUMENT_MASTER.md
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize, Serializer};
use std::{collections::{BTreeMap, HashMap}, io::{Read, Write}, path::{Path, PathBuf}};

pub const KITE_URL: &str = "https://api.kite.trade/instruments";
pub const ANGEL_URL: &str = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json";

/// Prices are stored as integers in units of 0.0000001 rupee, so tick checks are exact.
pub const SCALE: f64 = 10_000_000.0;
fn scaled(v: f64) -> i64 { (v * SCALE).round() as i64 }
fn as_rupees<S: Serializer>(v: &i64, s: S) -> Result<S::Ok, S::Error> { s.serialize_f64(*v as f64 / SCALE) }
fn as_rupees_opt<S: Serializer>(v: &Option<i64>, s: S) -> Result<S::Ok, S::Error> {
    match v { Some(v) => s.serialize_some(&(*v as f64 / SCALE)), None => s.serialize_none() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Kind { Equity, Future, Option, Index, Spot }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum OptionType { CE, PE }

/// What one broker needs in order to trade an instrument.
#[derive(Clone, Debug, Serialize)]
pub struct Leg {
    pub symbol: String,
    pub token: String,
    /// The number to put in the order's `quantity` field for ONE lot.
    pub qty_per_lot: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Instrument {
    /// "<exchange>:<exchange token>", e.g. "NFO:54749". Indices are "<exchange>:IDX:<token>"
    /// because brokers reuse stock token numbers for them.
    pub id: String,
    /// Readable name, e.g. "NFO NIFTY 2027-01-25 FUT".
    pub display: String,
    pub exchange: String,
    pub exchange_token: String,
    pub kind: Kind,
    /// False for indices and spot quotes, which cannot be ordered.
    pub tradable: bool,
    pub underlying: String,
    pub name: String,
    pub expiry: Option<NaiveDate>,
    #[serde(serialize_with = "as_rupees_opt")]
    pub strike: Option<i64>,
    pub option_type: Option<OptionType>,
    #[serde(serialize_with = "as_rupees")]
    pub tick_size: i64,
    /// Largest lot count allowed in a single order. None = unknown.
    pub max_lots_per_order: Option<i64>,
    pub zerodha: Option<Leg>,
    pub angel: Option<Leg>,
}

fn tradable(kind: Kind) -> bool { !matches!(kind, Kind::Index | Kind::Spot) }

fn make_id(exchange: &str, token: &str, kind: Kind) -> String {
    if kind == Kind::Index { format!("{exchange}:IDX:{token}") } else { format!("{exchange}:{token}") }
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct Report {
    pub total: usize,
    pub both_brokers: usize,
    pub zerodha_only: usize,
    pub angel_only: usize,
    /// Same exchange token but different contract details. Never linked.
    pub conflicts: usize,
    pub conflict_samples: Vec<String>,
    pub skipped_rows: usize,
    pub by_exchange: BTreeMap<String, usize>,
}

pub struct Master {
    pub date: String,
    pub items: Vec<Instrument>,
    by_id: HashMap<String, usize>,
    /// (exchange, broker symbol) to the broker quantity of one lot.
    lots: HashMap<(String, String), i64>,
    pub report: Report,
}

#[derive(Deserialize)]
struct KiteRow {
    instrument_token: String, exchange_token: String, tradingsymbol: String, name: String,
    expiry: String, strike: f64, tick_size: f64, lot_size: i64, instrument_type: String,
    segment: String, exchange: String,
}

#[derive(Deserialize)]
struct AngelRow {
    token: String, symbol: String, name: String, expiry: String, strike: String,
    lotsize: String, instrumenttype: String, exch_seg: String, tick_size: String,
    #[serde(default)] freeze_qty: String,
}

fn display(exchange: &str, underlying: &str, kind: Kind, expiry: Option<NaiveDate>, strike: Option<i64>, ot: Option<OptionType>) -> String {
    let mut out = format!("{exchange} {underlying}");
    if let Some(d) = expiry { out += &format!(" {d}"); }
    if let Some(s) = strike { out += &format!(" {}", s as f64 / SCALE); }
    match (kind, ot) {
        (_, Some(o)) => out += &format!(" {o:?}"),
        (Kind::Future, _) => out += " FUT",
        (Kind::Index, _) => out += " INDEX",
        _ => {}
    }
    out
}

fn from_kite(r: KiteRow) -> Instrument {
    let option_type = match r.instrument_type.as_str() { "CE" => Some(OptionType::CE), "PE" => Some(OptionType::PE), _ => None };
    let kind = if r.segment == "INDICES" { Kind::Index }
        else if option_type.is_some() { Kind::Option }
        else if r.instrument_type == "FUT" { Kind::Future }
        // NSE's commodity segment lists the spot underlying as "EQ".
        else if r.exchange == "NCO" || r.exchange == "MCX" { Kind::Spot }
        else { Kind::Equity };
    let underlying = if matches!(kind, Kind::Future | Kind::Option) { r.name.clone() } else { r.tradingsymbol.clone() };
    let expiry = NaiveDate::parse_from_str(&r.expiry, "%Y-%m-%d").ok();
    let strike = (kind == Kind::Option).then(|| scaled(r.strike));
    Instrument {
        id: make_id(&r.exchange, &r.exchange_token, kind), tradable: tradable(kind),
        display: display(&r.exchange, &underlying, kind, expiry, strike, option_type),
        exchange: r.exchange, exchange_token: r.exchange_token, kind, underlying, name: r.name, expiry, strike, option_type,
        tick_size: scaled(r.tick_size), max_lots_per_order: None,
        zerodha: Some(Leg { symbol: r.tradingsymbol, token: r.instrument_token, qty_per_lot: r.lot_size.max(1) }),
        angel: None,
    }
}

/// Returns the instrument with its freeze quantity still in Angel's own units.
fn from_angel(r: AngelRow) -> Option<(Instrument, i64)> {
    let t = r.instrumenttype.as_str();
    // Angel sends prices in paise (x100). Currency segment uses x10,000,000.
    let divisor = if r.exch_seg == "CDS" { SCALE } else { 100.0 };
    let price = |s: &str| s.parse::<f64>().ok().map(|v| scaled(v / divisor));
    // Most option symbols end in CE/PE. NCDEX puts it after NAME + DDMMMYY instead.
    let at = r.name.len() + 7;
    let middle = r.symbol.get(at..at + 2);
    let option_type = if !t.starts_with("OPT") { None }
        else if r.symbol.ends_with("CE") { Some(OptionType::CE) }
        else if r.symbol.ends_with("PE") { Some(OptionType::PE) }
        else if middle == Some("CE") { Some(OptionType::CE) }
        else if middle == Some("PE") { Some(OptionType::PE) }
        else { return None };
    let kind = if t.starts_with("OPT") { Kind::Option }
        else if t.starts_with("FUT") { Kind::Future }
        else if t == "AMXIDX" || t == "INDEX" { Kind::Index }
        else if t.is_empty() { Kind::Equity }
        else { Kind::Spot };
    let underlying = if matches!(kind, Kind::Future | Kind::Option) { r.name.clone() } else { r.symbol.clone() };
    let expiry = NaiveDate::parse_from_str(&r.expiry, "%d%b%Y").ok();
    let strike = if kind == Kind::Option { price(&r.strike) } else { None };
    let lot: i64 = r.lotsize.parse::<f64>().ok()? as i64;
    let freeze = r.freeze_qty.parse::<f64>().unwrap_or(0.0) as i64;
    let item = Instrument {
        id: make_id(&r.exch_seg, &r.token, kind), tradable: tradable(kind),
        display: display(&r.exch_seg, &underlying, kind, expiry, strike, option_type),
        exchange: r.exch_seg, exchange_token: r.token.clone(), kind, underlying, name: r.name, expiry, strike, option_type,
        tick_size: price(&r.tick_size)?, max_lots_per_order: None,
        zerodha: None,
        angel: Some(Leg { symbol: r.symbol, token: r.token, qty_per_lot: lot.max(1) }),
    };
    Some((item, freeze))
}

/// Why two rows with the same exchange token must NOT be treated as one instrument.
fn conflict(z: &Instrument, a: &Instrument) -> Option<&'static str> {
    let (zl, al) = (z.zerodha.as_ref()?, a.angel.as_ref()?);
    match z.kind {
        Kind::Future | Kind::Option => {
            if z.kind != a.kind { return Some("type"); }
            if z.expiry != a.expiry { return Some("expiry"); }
            if z.strike != a.strike || z.option_type != a.option_type { return Some("strike"); }
            // MCX is the one place where the brokers count quantity differently on purpose.
            if z.exchange != "MCX" && zl.qty_per_lot != al.qty_per_lot { return Some("lot size"); }
        }
        _ => {
            let same = al.symbol == zl.symbol || al.symbol.strip_prefix(zl.symbol.as_str()).is_some_and(|s| s.starts_with('-'));
            if !same { return Some("symbol"); }
        }
    }
    None
}

/// Largest order in lots. The published freeze quantity is the first REJECTED size, hence the -1.
fn max_lots(freeze: i64, angel_qty_per_lot: i64) -> Option<i64> {
    let lots = (freeze - 1) / angel_qty_per_lot;
    (freeze > 0 && lots > 0).then_some(lots)
}

impl Master {
    pub fn build(date: &str, kite_csv: &[u8], angel_json: &[u8]) -> Result<Self> {
        let mut report = Report::default();
        let mut items: Vec<Instrument> = Vec::with_capacity(200_000);
        let mut by_id: HashMap<String, usize> = HashMap::with_capacity(200_000);

        for row in csv::Reader::from_reader(kite_csv).deserialize::<KiteRow>() {
            let item = from_kite(row.context("Zerodha file format changed")?);
            if by_id.contains_key(&item.id) { report.skipped_rows += 1; continue; }
            by_id.insert(item.id.clone(), items.len());
            items.push(item);
        }
        let rows: Vec<AngelRow> = serde_json::from_slice(angel_json).context("Angel One file format changed")?;
        for row in rows {
            let Some((mut a, freeze)) = from_angel(row) else { report.skipped_rows += 1; continue };
            let lots = max_lots(freeze, a.angel.as_ref().unwrap().qty_per_lot);
            match by_id.get(&a.id).copied() {
                Some(i) => {
                    let z = &mut items[i];
                    if z.angel.is_some() { report.skipped_rows += 1; continue; }
                    if let Some(why) = conflict(z, &a) {
                        report.conflicts += 1;
                        if report.conflict_samples.len() < 20 {
                            report.conflict_samples.push(format!("{} {why}: Zerodha '{}' / Angel '{}'", a.id, z.display, a.display));
                        }
                        continue;
                    }
                    z.angel = a.angel;
                    z.max_lots_per_order = lots;
                }
                None => {
                    a.max_lots_per_order = lots;
                    by_id.insert(a.id.clone(), items.len());
                    items.push(a);
                }
            }
        }
        report.total = items.len();
        for i in &items {
            match (&i.zerodha, &i.angel) {
                (Some(_), Some(_)) => report.both_brokers += 1,
                (Some(_), None) => report.zerodha_only += 1,
                _ => report.angel_only += 1,
            }
            *report.by_exchange.entry(i.exchange.clone()).or_default() += 1;
        }
        let lots = items.iter().flat_map(|i| [&i.zerodha, &i.angel].into_iter().flatten()
            .map(move |l| ((i.exchange.clone(), l.symbol.clone()), l.qty_per_lot))).collect();
        Ok(Self { date: date.into(), items, by_id, lots, report })
    }

    /// Lot size of a position, which a broker reports by its own symbol.
    pub fn lot_size(&self, exchange: &str, symbol: &str) -> Option<i64> {
        self.lots.get(&(exchange.to_string(), symbol.to_string())).copied()
    }

    pub fn get(&self, id: &str) -> Option<&Instrument> {
        self.by_id.get(id).map(|&i| &self.items[i])
    }

    /// Every word must appear in the display name or a broker symbol. Nearest expiry first.
    pub fn search(&self, query: &str, exchange: Option<&str>, kind: Option<Kind>, limit: usize) -> Vec<&Instrument> {
        let words: Vec<String> = query.split_whitespace().map(str::to_uppercase).collect();
        let first = words.first().cloned().unwrap_or_default();
        let mut hits: Vec<&Instrument> = self.items.iter().filter(|i| {
            exchange.is_none_or(|e| i.exchange == e) && kind.is_none_or(|k| i.kind == k) && {
                let mut hay = i.display.to_uppercase();
                for leg in [&i.zerodha, &i.angel].into_iter().flatten() { hay += " "; hay += &leg.symbol; }
                words.iter().all(|w| hay.contains(w.as_str()))
            }
        }).collect();
        hits.sort_by(|a, b| (a.underlying != first, a.kind == Kind::Index, a.expiry, a.strike, &a.display)
            .cmp(&(b.underlying != first, b.kind == Kind::Index, b.expiry, b.strike, &b.display)));
        hits.truncate(limit);
        hits
    }
}

async fn download(client: &reqwest::Client, url: &str) -> Result<Vec<u8>> {
    Ok(client.get(url).send().await?.error_for_status()?.bytes().await?.to_vec())
}

/// The files are saved compressed, about a tenth of their size. Written beside and then renamed, so a half
/// written file is never taken for a whole one.
fn save_packed(path: &Path, bytes: &[u8]) -> Result<()> {
    let part = path.with_extension("part");
    let mut writer = flate2::write::GzEncoder::new(std::fs::File::create(&part)?, flate2::Compression::default());
    writer.write_all(bytes)?;
    writer.finish()?.sync_all()?;
    std::fs::rename(&part, path)?;
    Ok(())
}

fn read_packed(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    flate2::read::GzDecoder::new(std::fs::File::open(path)?).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Removes every other day's folder, and anything in today's that is not one of its two files. Only folders
/// named as a date are touched, so nothing else kept beside them can be lost.
fn keep_only(dir: &Path, date: &str) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !entry.path().is_dir() || NaiveDate::parse_from_str(&name, "%Y-%m-%d").is_err() { continue; }
        if name != date {
            if let Err(e) = std::fs::remove_dir_all(entry.path()) { tracing::warn!("could not delete old instrument files {name}: {e}"); }
            continue;
        }
        for file in std::fs::read_dir(entry.path()).into_iter().flatten().flatten() {
            if !["zerodha.csv.gz", "angel.json.gz"].contains(&file.file_name().to_string_lossy().as_ref()) {
                let _ = std::fs::remove_file(file.path());
            }
        }
    }
}

/// True if the saved file can stand for today. One fetched before 08:30 IST may still be the previous day's list,
/// so from 08:30 on it is fetched again.
fn still_good(path: &Path, date: &str) -> bool {
    let Ok(saved) = std::fs::metadata(path).and_then(|m| m.modified()) else { return false };
    let ist = chrono::FixedOffset::east_opt(19_800).unwrap();
    let ready = |t: chrono::DateTime<chrono::FixedOffset>| (t.format("%Y-%m-%d").to_string(), t.format("%H:%M").to_string());
    let (now_day, now_time) = ready(chrono::Utc::now().with_timezone(&ist));
    let (saved_day, saved_time) = ready(chrono::DateTime::<chrono::Utc>::from(saved).with_timezone(&ist));
    !(now_day == date && now_time.as_str() >= "08:30" && (saved_day.as_str() < date || saved_time.as_str() < "08:30"))
}

/// Today's master, using files already saved today unless `force` is set. Once the new files are saved and
/// checked, every earlier day's files are deleted.
/// These files are public and need no login, so they are fetched directly, not through client proxies.
pub async fn load(dir: PathBuf, date: String, force: bool, previous_total: usize) -> Result<Master> {
    let day = dir.join(&date);
    let (kite_path, angel_path) = (day.join("zerodha.csv.gz"), day.join("angel.json.gz"));
    let cached = !force && still_good(&kite_path, &date) && still_good(&angel_path, &date);
    let (kite, angel) = if cached {
        let (k, a) = (kite_path.clone(), angel_path.clone());
        tokio::task::spawn_blocking(move || Ok::<_, anyhow::Error>((read_packed(&k)?, read_packed(&a)?))).await??
    } else {
        let client = reqwest::Client::builder().timeout(std::time::Duration::from_secs(180)).build()?;
        tokio::try_join!(download(&client, KITE_URL), download(&client, ANGEL_URL))?
    };
    tokio::task::spawn_blocking(move || {
        let master = Master::build(&date, &kite, &angel)?;
        let r = &master.report;
        // Guard against a truncated or empty file replacing a good master.
        if r.both_brokers < 1000 || r.total < previous_total / 2 {
            bail!("instrument files look incomplete ({} total, {} on both brokers); not using them", r.total, r.both_brokers);
        }
        std::fs::create_dir_all(&day)?;
        if !cached {
            save_packed(&kite_path, &kite)?;
            save_packed(&angel_path, &angel)?;
        }
        keep_only(&dir, &date); // only after today's are safely saved
        Ok(master)
    }).await?
}

#[cfg(test)]
mod tests {
    use super::*;

    const KITE: &str = "instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
1,54749,NIFTY27JANFUT,NIFTY,0,2027-01-25,0,0.1,65,FUT,NFO-FUT,NFO
2,576264,CRUDEOIL26DECFUT,CRUDEOIL,0,2026-12-18,0,1,1,FUT,MCX-FUT,MCX
3,3045,SBIN,STATE BANK OF INDIA,0,,0,0.05,1,EQ,NSE,NSE
4,13344,USDINR27205FUT,USDINR,0,2027-02-05,0,0.0025,1,FUT,CDS-FUT,CDS
5,999,OTHER27JANFUT,OTHER,0,2027-01-25,0,0.05,10,FUT,NFO-FUT,NFO
";

    fn angel(token: &str, symbol: &str, name: &str, expiry: &str, lot: &str, kind: &str, ex: &str, tick: &str, freeze: &str) -> String {
        format!(r#"{{"token":"{token}","symbol":"{symbol}","name":"{name}","expiry":"{expiry}","strike":"-1.000000","lotsize":"{lot}","instrumenttype":"{kind}","exch_seg":"{ex}","tick_size":"{tick}","freeze_qty":"{freeze}"}}"#)
    }

    #[test]
    fn old_days_are_deleted_and_today_is_kept_compressed() {
        let dir = std::env::temp_dir().join(format!("te-inst-{}", uuid::Uuid::new_v4()));
        for name in ["2026-12-18", "2026-12-19", "2026-12-20", "not-a-date"] { std::fs::create_dir_all(dir.join(name)).unwrap(); }
        std::fs::write(dir.join("2026-12-19").join("angel.json"), "old").unwrap();
        std::fs::write(dir.join("2026-12-20").join("canonical.csv"), "left over").unwrap();
        std::fs::write(dir.join("notes.txt"), "mine").unwrap();
        let body = "token,symbol,expiry\n".repeat(5_000);
        let saved = dir.join("2026-12-20").join("angel.json.gz");
        save_packed(&saved, body.as_bytes()).unwrap();
        keep_only(&dir, "2026-12-20");
        assert_eq!(read_packed(&saved).unwrap(), body.as_bytes());
        assert!(std::fs::metadata(&saved).unwrap().len() < body.len() as u64 / 10);
        assert!(!dir.join("2026-12-18").exists() && !dir.join("2026-12-19").exists() && !dir.join("2026-12-20").join("canonical.csv").exists());
        assert!(dir.join("not-a-date").exists() && dir.join("notes.txt").exists(), "only dated folders are touched");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn normalises_both_brokers() {
        let json = format!("[{}]", [
            angel("54749", "NIFTY25JAN27FUT", "NIFTY", "25JAN2027", "65", "FUTIDX", "NFO", "10.000000", "1801"),
            angel("576264", "CRUDEOIL18DEC26FUT", "CRUDEOIL", "18DEC2026", "100", "FUTCOM", "MCX", "100.000000", "10000"),
            angel("3045", "SBIN-EQ", "SBIN", "", "1", "", "NSE", "5.000000", "0"),
            angel("13344", "USDINR27205FUT", "USDINR", "05FEB2027", "1", "FUTCUR", "CDS", "25000.000000", "10000"),
            angel("999", "OTHER25JAN27FUT", "OTHER", "25JAN2027", "20", "FUTSTK", "NFO", "5.000000", "0"),
        ].join(","));
        let m = Master::build("2026-12-16", KITE.as_bytes(), json.as_bytes()).unwrap();
        let nifty = m.get("NFO:54749").unwrap();
        assert_eq!(nifty.max_lots_per_order, Some(27));
        assert_eq!(nifty.display, "NFO NIFTY 2027-01-25 FUT");
        let crude = m.get("MCX:576264").unwrap();
        assert_eq!(crude.zerodha.as_ref().unwrap().qty_per_lot, 1);
        assert_eq!(crude.angel.as_ref().unwrap().qty_per_lot, 100);
        assert_eq!(m.get("NSE:3045").unwrap().angel.as_ref().unwrap().symbol, "SBIN-EQ");
        assert_eq!(m.get("CDS:13344").unwrap().tick_size, scaled(0.0025));
        // Different lot size outside MCX is a conflict: Angel is not linked.
        assert!(m.get("NFO:999").unwrap().angel.is_none());
        assert_eq!(m.report.conflicts, 1);
        assert_eq!(m.search("nifty fut", None, None, 10).len(), 1);

        // An index sharing a stock's token must not hide the stock.
        let kite = format!("{KITE}6,3045,NIFTY IT,NIFTY IT,0,,0,0,0,EQ,INDICES,NSE\n");
        let m = Master::build("2026-12-16", kite.as_bytes(), json.as_bytes()).unwrap();
        assert!(m.get("NSE:3045").unwrap().angel.is_some());
        assert!(!m.get("NSE:IDX:3045").unwrap().tradable);
    }
}
