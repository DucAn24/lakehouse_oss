# Re-register Debezium connectors (connectors/*.json) — runnable from anywhere
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

docker compose run --rm connect-init
if ($LASTEXITCODE -ne 0) {
    Write-Error "connect-init failed."
    exit 1
}

Write-Host "`nCurrent connectors:" -ForegroundColor Cyan
curl.exe -fsS http://localhost:8083/connectors
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to query Kafka Connect connectors."
    exit 1
}
