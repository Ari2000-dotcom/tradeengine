# Builds TradeExecutor-Setup.exe, the single file to copy to a server.
$root = $PSScriptRoot
foreach ($step in @(@("frontend", "npm run build"), @("backend", "cargo build --release"), @("desktop", "cargo build --release"), @("installer", "cargo build --release"))) {
    Push-Location "$root\$($step[0])"
    if ($step[0] -eq "frontend" -and -not (Test-Path node_modules)) { npm install }
    Invoke-Expression $step[1]
    $code = $LASTEXITCODE
    Pop-Location
    if ($code -ne 0) { exit $code }
}
Copy-Item "$root\installer\target\release\setup.exe" "$root\TradeExecutor-Setup.exe" -Force
Write-Host "Made $root\TradeExecutor-Setup.exe"
