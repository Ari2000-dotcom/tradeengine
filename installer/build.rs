//! Puts the built programs and the screen's files inside the setup program, and gives it the logo.
//! Build the engine, the screen and the desktop app first; make-setup.ps1 does all of it in order.
use std::{env, fs, path::{Path, PathBuf}};

fn main() {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap()).join("..");
    let mut files = vec![
        ("trade-engine.exe".to_string(), root.join("backend/target/release/trade-engine.exe")),
        ("trade-executor.exe".to_string(), root.join("desktop/target/release/trade-executor.exe")),
    ];
    screen(&root.join("frontend/dist"), "web", &mut files);
    let mut list = String::from("static FILES: &[(&str, &[u8])] = &[\n");
    for (name, path) in &files {
        let path = fs::canonicalize(path).unwrap_or_else(|_| panic!("build this first: {}", path.display()));
        println!("cargo:rerun-if-changed={}", path.display());
        list += &format!("    ({name:?}, include_bytes!({:?})),\n", path.display().to_string());
    }
    list += "];\n";
    fs::write(Path::new(&env::var("OUT_DIR").unwrap()).join("payload.rs"), list).unwrap();
    let mut resource = winresource::WindowsResource::new();
    resource.set_icon("../desktop/icons/icon.ico").set("ProductName", "Trade Executor").set("FileDescription", "Trade Executor Setup");
    resource.compile().unwrap();
}

fn screen(dir: &Path, under: &str, out: &mut Vec<(String, PathBuf)>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    for entry in fs::read_dir(dir).unwrap_or_else(|_| panic!("build the screen first: {}", dir.display())).flatten() {
        let name = format!("{under}/{}", entry.file_name().to_string_lossy());
        if entry.path().is_dir() { screen(&entry.path(), &name, out); } else { out.push((name, entry.path())); }
    }
}
