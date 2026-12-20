//! The desktop window. It shows the same screen as the browser did, served by the engine on this computer.
//! The engine is a separate process: closing this window leaves it running, so stop-losses stay watched.
//! Settings and data live in C:\\ProgramData\\TradeExecutor, so replacing the program folder loses nothing.
#![windows_subsystem = "windows"]

use std::{collections::HashMap, fs, io::{Read, Write}, net::{TcpStream, ToSocketAddrs}, path::{Path, PathBuf}, process::{Command, Stdio}, time::{Duration, Instant}};
use tauri::{webview::NewWindowResponse, WebviewUrl, WebviewWindowBuilder};

/// How long a freshly started engine may take before it accepts connections.
const START_WAIT: Duration = Duration::from_secs(30);

/// The program folder: an installed one has the engine beside this program; a built project has run.ps1 above it.
fn project() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    if let Some(dir) = exe.parent().filter(|d| d.join("trade-engine.exe").is_file()) { return Some(dir.to_path_buf()); }
    exe.ancestors().find(|dir| dir.join("run.ps1").is_file()).map(PathBuf::from)
}

/// Where the settings and the data are kept.
fn data_folder() -> Option<PathBuf> {
    std::env::var_os("PROGRAMDATA").map(|base| PathBuf::from(base).join("TradeExecutor"))
}

/// Everything under ProgramData is readable by every Windows user by default; this folder holds the keys.
fn keep_private(folder: &Path) -> bool {
    let Ok(user) = std::env::var("USERNAME") else { return false };
    let mut command = Command::new("icacls");
    command.arg(folder).args(["/inheritance:r", "/grant:r"]).arg(format!("{user}:(OI)(CI)F"))
        .args(["*S-1-5-32-544:(OI)(CI)F", "*S-1-5-18:(OI)(CI)F"]); // Administrators and Windows itself
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000); // no console window
    }
    command.stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
}

fn secret(bytes: usize) -> Option<String> {
    let mut raw = vec![0u8; bytes];
    getrandom::getrandom(&mut raw).ok()?;
    Some(raw.iter().map(|b| format!("{b:02x}")).collect())
}

/// Makes sure the data folder has its settings. The first time, those and the database of an earlier setup in the
/// program folder are copied over; with none, new settings are made. Nothing already there is ever replaced.
fn prepare(root: &Path, data: &Path) -> std::io::Result<()> {
    fs::create_dir_all(data)?;
    // Every start, before anything is put in it. A folder someone else made and kept is not used.
    if !keep_private(data) { return Err(std::io::Error::other("the data folder could not be made private")); }
    let env = data.join(".env");
    if env.is_file() { return Ok(()); }
    // An earlier setup: the folder used before this one, or the program folder itself.
    let before = std::env::var_os("LOCALAPPDATA").map(|base| PathBuf::from(base).join("TradeExecutor"));
    let earlier = before.map(|dir| (dir.join(".env"), dir)).into_iter().chain([(root.join(".env"), root.join("backend"))])
        .find(|(env, _)| env.is_file());
    if let Some((old, folder)) = earlier {
        for name in ["trade.db", "trade.db-wal", "trade.db-shm", "accounts.parquet"] {
            let from = folder.join(name);
            if from.is_file() && !data.join(name).exists() { fs::copy(from, data.join(name))?; }
        }
        fs::copy(old, env)?; // last: its presence means the copy is complete
        return Ok(());
    }
    // A database without its key could not be opened with a new one.
    if data.join("trade.db").exists() || data.join("accounts.parquet").exists() { return Ok(()); }
    let (Some(token), Some(key)) = (secret(16), secret(32)) else { return Ok(()) };
    fs::write(env, format!("APP_TOKEN={token}\r\nMASTER_KEY={key}\r\nLIVE_TRADING=false\r\nSERVER_MAC=\r\n"))
}

/// NAME=value lines of .env, read the same way run.ps1 reads them.
fn settings(data: &Path) -> HashMap<String, String> {
    let text = fs::read_to_string(data.join(".env")).unwrap_or_default();
    text.lines().map(str::trim).filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split_once('='))
        .map(|(name, value)| (name.trim().to_string(), value.trim().to_string())).collect()
}

fn listening(address: &str) -> bool {
    address.to_socket_addrs().into_iter().flatten().any(|a| TcpStream::connect_timeout(&a, Duration::from_millis(300)).is_ok())
}

/// Starts the engine in the background with no console window, writing to engine.log in the data folder.
fn start_engine(root: &Path, data: &Path, env: &HashMap<String, String>) -> std::io::Result<()> {
    let log = fs::OpenOptions::new().create(true).append(true).open(data.join("engine.log"))?;
    let installed = root.join("trade-engine.exe");
    let (engine, screen) = if installed.is_file() { (installed, root.join("web")) }
        else { (root.join("backend").join("target").join("release").join("trade-engine.exe"), root.join("frontend").join("dist")) };
    let mut command = Command::new(engine);
    command.current_dir(data).env("NO_COLOR", "1")
        .env("DB_PATH", data.join("trade.db")).env("INSTRUMENT_DIR", data.join("instruments"))
        .env("STATIC_DIR", screen).envs(env)
        .stdin(Stdio::null()).stdout(log.try_clone()?).stderr(log);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const NO_WINDOW: u32 = 0x0800_0000;
        const OWN_GROUP: u32 = 0x0000_0200; // a Ctrl+C elsewhere must not stop it
        command.creation_flags(NO_WINDOW | OWN_GROUP);
    }
    command.spawn().map(|_| ())
}

/// What is on a port.
#[derive(Clone, Copy, PartialEq)]
enum Port {
    Free,
    /// Our engine, taking our password and serving the screen.
    Ready,
    /// A Trade Executor engine that cannot be used: another password, or its screen files are gone.
    Stale,
    /// Some other program.
    Other,
}

/// Status and reply of one GET, or None if nothing sensible came back.
fn get(address: &str, path: &str) -> Option<(u16, String)> {
    let mut stream = address.to_socket_addrs().ok()?.find_map(|a| TcpStream::connect_timeout(&a, Duration::from_millis(500)).ok())?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    write!(stream, "GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n").ok()?;
    let mut reply = Vec::new();
    let _ = stream.take(65_536).read_to_end(&mut reply);
    let reply = String::from_utf8_lossy(&reply).into_owned();
    Some((reply.split(' ').nth(1)?.parse().ok()?, reply))
}

/// True if the engine there knows our password. It is asked to prove it; the password is not sent.
fn knows_password(address: &str, token: &str) -> bool {
    use hmac::Mac;
    let Some(nonce) = secret(16) else { return false };
    let Ok(mut mac) = hmac::Hmac::<sha2::Sha256>::new_from_slice(token.as_bytes()) else { return false };
    mac.update(nonce.as_bytes());
    let proof: String = mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
    !token.is_empty() && get(address, &format!("/api/whoami?nonce={nonce}")).is_some_and(|(status, reply)| status == 200 && reply.contains(&proof))
}

fn probe(address: &str, token: &str) -> Port {
    if !listening(address) { return Port::Free; }
    if knows_password(address, token) {
        return if get(address, "/").is_some_and(|(status, _)| status == 200) { Port::Ready } else { Port::Stale };
    }
    // An engine of ours that cannot be used (older, or another password) answers like this.
    if get(address, "/api/accounts").is_some_and(|(status, reply)| status == 401 && reply.contains("wrong app password")) { Port::Stale } else { Port::Other }
}

/// True if an engine process exists on this computer, on any port.
fn engine_running() -> bool {
    let mut command = Command::new("tasklist");
    command.args(["/FI", "IMAGENAME eq trade-engine.exe", "/NH"]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000);
    }
    command.output().is_ok_and(|o| String::from_utf8_lossy(&o.stdout).to_lowercase().contains("trade-engine.exe"))
}

const NOT_PRIVATE: &str = "The data folder C:\\\\ProgramData\\\\TradeExecutor could not be made private to this Windows user, so it is not used.";
const NOT_STARTED: &str = "The engine could not be started.";
const OLDER: &str = "An older copy of the engine is still running and cannot be used. With no open positions, end trade-engine.exe in Task Manager, then open Trade Executor again.";
const NO_PORT: &str = "Other programs are using all the ports from 8080 to 8089.";

/// The engine's address once it is usable, or why there is none; and the app password.
fn engine() -> (Result<String, &'static str>, String) {
    let (root, data) = (project(), data_folder());
    // Nothing is copied while an engine is running: its database is in use.
    let running = engine_running();
    if let (false, Some(root), Some(data)) = (running, &root, &data) { if prepare(root, data).is_err() { return (Err(NOT_PRIVATE), String::new()); } }
    let env = data.as_deref().map(settings).unwrap_or_default();
    let token = env.get("APP_TOKEN").cloned().unwrap_or_default();
    (start(root, data, env, &token, running), token)
}

fn start(root: Option<PathBuf>, data: Option<PathBuf>, mut env: HashMap<String, String>, token: &str, running: bool) -> Result<String, &'static str> {
    let bind = env.get("BIND").cloned().unwrap_or_else(|| "127.0.0.1:8080".into()).replace("0.0.0.0", "127.0.0.1");
    let (host, first) = bind.rsplit_once(':').and_then(|(h, p)| Some((h.to_string(), p.parse::<u16>().ok()?))).ok_or(NOT_STARTED)?;
    let addresses: Vec<String> = (first..first.saturating_add(10)).map(|port| format!("{host}:{port}")).collect();
    let ready = || addresses.iter().find(|a| probe(a, token) == Port::Ready).cloned();
    if let Some(address) = ready() { return Ok(address); }
    if token.is_empty() { return Err(NOT_STARTED); }
    // Never a second engine: both would place stop-losses. One that was only just launched is given time.
    let address = if running {
        None
    } else {
        let free = addresses.iter().find(|a| !listening(a)).cloned().ok_or(NO_PORT)?;
        env.insert("BIND".into(), free.clone());
        start_engine(&root.ok_or(NOT_STARTED)?, &data.ok_or(NOT_STARTED)?, &env).map_err(|_| NOT_STARTED)?;
        Some(free)
    };
    let started = Instant::now();
    let patience = if address.is_some() { START_WAIT } else { Duration::from_secs(12) };
    while started.elapsed() < patience {
        if let Some(found) = ready() { return Ok(found); }
        std::thread::sleep(Duration::from_millis(200));
    }
    Err(if address.is_none() { OLDER } else { NOT_STARTED })
}

fn main() {
    let (address, token) = engine();
    // Signs this window in, only on the engine's own address. Without an engine, says why on the error page.
    let sign_in = match &address {
        Ok(a) if token.chars().all(|c| c.is_ascii_alphanumeric()) =>
            format!("if (location.host === '{a}') sessionStorage.setItem('token', '{token}');"),
        Ok(_) => String::new(),
        Err(why) => format!("addEventListener('DOMContentLoaded', () => {{ const p = document.getElementById('why'); if (p) p.textContent = '{why}'; }});"),
    };
    tauri::Builder::default()
        .setup(move |app| {
            let page = match address.as_ref().ok().and_then(|a| format!("http://{a}").parse().ok()) {
                Some(url) => WebviewUrl::External(url),
                None => WebviewUrl::App("index.html".into()),
            };
            WebviewWindowBuilder::new(app, "main", page)
                .title("Trade Executor")
                .initialization_script(&sign_in)
                .inner_size(1400.0, 850.0)
                .maximized(true)
                .disable_drag_drop_handler() // the screen handles its own drag and drop
                // A broker's login page opens in the normal browser: its address bar holds the code to copy back.
                .on_new_window(|url, _| {
                    if url.scheme() == "https" {
                        let _ = Command::new("rundll32").args(["url.dll,FileProtocolHandler", url.as_str()]).spawn();
                    }
                    NewWindowResponse::Deny
                })
                .build()?;
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("could not open the window");
}
