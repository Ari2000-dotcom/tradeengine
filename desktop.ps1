# Builds Trade Executor as a desktop app, puts a shortcut on the desktop and opens it.
$root = $PSScriptRoot
if (Get-Process trade-engine -ErrorAction SilentlyContinue) {
    Write-Host "The engine is running, so it cannot be rebuilt. Close it first (Task Manager > trade-engine.exe, or Ctrl+C where run.ps1 runs)."
    Write-Host "While it is stopped, no stop-loss is watched."
    exit 1
}
& "$root\run.ps1" -BuildOnly
if ($LASTEXITCODE -ne 0) { exit 1 }
Push-Location "$root\desktop"
cargo build --release
$built = $LASTEXITCODE
Pop-Location
if ($built -ne 0) { exit 1 }

$exe = "$root\desktop\target\release\trade-executor.exe"
$link = (New-Object -ComObject WScript.Shell).CreateShortcut((Join-Path ([Environment]::GetFolderPath("Desktop")) "Trade Executor.lnk"))
$link.TargetPath = $exe
$link.WorkingDirectory = $root
$link.Save()
Write-Host "Shortcut 'Trade Executor' is on the desktop."
Start-Process $exe
