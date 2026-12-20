//! Trade Executor Setup: one file that installs or updates the app for the Windows user who runs it.
//! `/S` installs without questions or shortcuts; `/D=folder` chooses where.
#![windows_subsystem = "windows"]

use std::{fs, os::windows::process::CommandExt, path::{Path, PathBuf}, process::Command};

include!(concat!(env!("OUT_DIR"), "/payload.rs"));

const NO_WINDOW: u32 = 0x0800_0000;
/// Microsoft's own installer for the part of Edge that draws the window.
const WEBVIEW: &str = "https://go.microsoft.com/fwlink/p/?LinkId=2124703";
const WEBVIEW_ID: &str = "{F3017226-FE2A-4295-8BDF-00C3A9A7E4C5}";

#[link(name = "user32")]
extern "system" {
    fn MessageBoxW(window: *const u8, text: *const u16, title: *const u16, kind: u32) -> i32;
}

fn message(text: &str, kind: u32) -> i32 {
    let wide = |s: &str| s.encode_utf16().chain([0]).collect::<Vec<u16>>();
    unsafe { MessageBoxW(std::ptr::null(), wide(text).as_ptr(), wide("Trade Executor Setup").as_ptr(), kind) }
}
/// Yes / No.
fn ask(text: &str) -> bool { message(text, 0x04 | 0x20) == 6 }
fn tell(text: &str) { message(text, 0x40); }
fn warn(text: &str) { message(text, 0x30); }

fn powershell(script: &str) -> Option<String> {
    let out = Command::new("powershell").args(["-NoProfile", "-NonInteractive", "-Command", script]).creation_flags(NO_WINDOW).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}
/// Inside single quotes in PowerShell.
fn quoted(path: &Path) -> String { path.display().to_string().replace('\'', "''") }

fn running() -> bool {
    powershell("@(Get-Process trade-engine,trade-executor -ErrorAction SilentlyContinue).Count").is_some_and(|n| n != "0")
}

fn has_webview() -> bool {
    [r"HKLM\SOFTWARE\WOW6432Node\Microsoft\EdgeUpdate\Clients", r"HKLM\SOFTWARE\Microsoft\EdgeUpdate\Clients", r"HKCU\Software\Microsoft\EdgeUpdate\Clients"]
        .iter().any(|key| Command::new("reg").args(["query", &format!(r"{key}\{WEBVIEW_ID}"), "/v", "pv"]).creation_flags(NO_WINDOW).output()
            .is_ok_and(|o| o.status.success() && !String::from_utf8_lossy(&o.stdout).contains("0.0.0.0")))
}

fn install_webview() -> bool {
    let file = std::env::temp_dir().join("MicrosoftEdgeWebview2Setup.exe");
    let script = format!("$ProgressPreference='SilentlyContinue'; [Net.ServicePointManager]::SecurityProtocol='Tls12'; \
        Invoke-WebRequest '{WEBVIEW}' -OutFile '{0}' -UseBasicParsing; \
        if ((Get-AuthenticodeSignature '{0}').Status -ne 'Valid') {{ exit 1 }}; \
        Start-Process '{0}' -ArgumentList '/silent /install' -Wait", quoted(&file));
    powershell(&script).is_some() && has_webview()
}

fn copy_files(folder: &Path) -> std::io::Result<()> {
    // The screen's files are named by their contents, so an update would otherwise leave the old ones behind.
    let _ = fs::remove_dir_all(folder.join("web"));
    for (name, bytes) in FILES {
        let path = folder.join(name);
        if let Some(parent) = path.parent() { fs::create_dir_all(parent)?; }
        fs::write(path, bytes)?;
    }
    Ok(())
}

fn shortcuts(app: &Path) -> bool {
    powershell(&format!("$shell = New-Object -ComObject WScript.Shell; \
        foreach ($place in 'Desktop','Programs') {{ $link = $shell.CreateShortcut((Join-Path ([Environment]::GetFolderPath($place)) 'Trade Executor.lnk')); \
        $link.TargetPath = '{0}'; $link.WorkingDirectory = '{1}'; $link.IconLocation = '{0},0'; $link.Save() }}",
        quoted(app), quoted(app.parent().unwrap_or(app)))).is_some()
}

fn main() {
    std::process::exit(install());
}

fn install() -> i32 {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let silent = arguments.iter().any(|a| a.eq_ignore_ascii_case("/S"));
    let chosen = arguments.iter().find_map(|a| a.strip_prefix("/D=")).map(PathBuf::from);
    let Some(folder) = chosen.or_else(|| std::env::var_os("LOCALAPPDATA").map(|base| PathBuf::from(base).join("Programs").join("TradeExecutor"))) else { return 1 };

    if !silent && !ask(&format!("Install Trade Executor?\n\nProgram: {}\nYour accounts and settings: C:\\ProgramData\\TradeExecutor (kept on updates)", folder.display())) {
        return 0;
    }
    if running() {
        // Never stopped without a person saying so: stop-losses are watched by it.
        if silent { return 2; }
        if !ask("Trade Executor is running and must close to be updated.\n\nWhile it is closed NO stop-loss is watched. Do this only with no open positions.\n\nClose it now?") {
            return 0;
        }
        let _ = powershell("Get-Process trade-executor,trade-engine -ErrorAction SilentlyContinue | Stop-Process -Force; Start-Sleep -Seconds 2");
    }
    if let Err(e) = copy_files(&folder) {
        if !silent { warn(&format!("Could not install into {}:\n{e}", folder.display())); }
        return 1;
    }
    let window = has_webview() || install_webview();
    let app = folder.join("trade-executor.exe");
    if silent { return if window { 0 } else { 3 }; }
    let linked = shortcuts(&app);
    if !window {
        warn("Installed, but Microsoft Edge WebView2 could not be added, and the window needs it.\nInstall 'WebView2 Runtime' from Microsoft's website, then open Trade Executor.");
        return 3;
    }
    let note = if linked { "There is a Trade Executor icon on the desktop.".into() } else { format!("No desktop icon could be made. Open: {}", app.display()) };
    if ask(&format!("Installed.\n{note}\n\nOpen it now?")) {
        if Command::new(&app).current_dir(&folder).spawn().is_err() { tell(&format!("Open it from: {}", app.display())); }
    }
    0
}
