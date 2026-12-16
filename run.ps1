# Builds and starts Trade Executor at http://127.0.0.1:8080
$root = $PSScriptRoot
$envFile = Join-Path $root ".env"
if (-not (Test-Path $envFile)) {
    function New-Hex([int]$n) {
        $b = New-Object byte[] $n
        [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($b)
        -join ($b | ForEach-Object { $_.ToString("x2") })
    }
    @("APP_TOKEN=$(New-Hex 16)", "MASTER_KEY=$(New-Hex 32)", "LIVE_TRADING=false", "SERVER_MAC=") |
        Set-Content -Path $envFile -Encoding ascii
    Write-Host "Created .env. Your app password is the APP_TOKEN line. Back up MASTER_KEY."
}
Get-Content $envFile | Where-Object { $_ -match "^\s*[^#].*=" } | ForEach-Object {
    $name, $value = $_ -split "=", 2
    Set-Item -Path "env:$($name.Trim())" -Value $value.Trim()
}
Push-Location "$root\frontend"
if (-not (Test-Path node_modules)) { npm install }
npm run build
Pop-Location
Push-Location "$root\backend"
cargo run --release
Pop-Location
