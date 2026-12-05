# Seed Olist + Clickstream data into PostgreSQL (Docker Compose)
# Dataset is mounted read-only at postgres:/data, postgres/sql/ at postgres:/sql
# Run from lakehouse_docker directory:  .\scripts\seed-data.ps1

$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

# Load POSTGRES_USER / POSTGRES_DB from .env if present
$envVars = @{}
if (Test-Path ".env") {
    Get-Content ".env" | ForEach-Object {
        if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$') {
            $envVars[$Matches[1]] = $Matches[2].Trim('"', "'")
        }
    }
}
$PgUser = if ($envVars["POSTGRES_USER"]) { $envVars["POSTGRES_USER"] } else { "postgres" }
$PgDb   = if ($envVars["POSTGRES_DB"])   { $envVars["POSTGRES_DB"] }   else { "orders" }

Write-Host "Checking PostgreSQL container (user=$PgUser, db=$PgDb)..." -ForegroundColor Yellow
docker compose exec -T postgres pg_isready -U $PgUser -d $PgDb
if ($LASTEXITCODE -ne 0) {
    Write-Error "PostgreSQL is not ready! Run 'docker compose up -d' first."
    exit 1
}

# SQL files reference /tmp/olist and /tmp/clickstream paths -> symlink to /data
docker compose exec -T postgres sh -c "ln -sfn /data/olist /tmp/olist && ln -sfn /data/clickstream /tmp/clickstream"

$Scripts = @(
    "create_tables.sql",
    "import_raw.sql",
    "create_clickstream_tables.sql",
    "import_clickstream.sql"
)
foreach ($s in $Scripts) {
    Write-Host "Running $s ..." -ForegroundColor Yellow
    docker compose exec -T postgres psql -U $PgUser -d $PgDb -f "/sql/$s"
    if ($LASTEXITCODE -ne 0) {
        Write-Error "$s failed."
        exit 1
    }
}

Write-Host "PostgreSQL Data Seeding Completed Successfully!" -ForegroundColor Green
