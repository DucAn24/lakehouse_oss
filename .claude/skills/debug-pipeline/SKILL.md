---
name: debug-pipeline
description: Fast diagnostic runbook for failures in the Docker Compose lakehouse (Airflow, Spark, Debezium/Kafka, Polaris, Trino, SeaweedFS, FastAPI, Catalog API, Portal).
---

Run from the repo root (PowerShell + `curl.exe`). Trace to the **first** failing stage before proposing a fix.

### 1. Stack & Health Triage
```powershell
docker compose --profile apps ps -a
curl.exe -s http://localhost:8182/q/health   # Polaris
curl.exe -s http://localhost:8000/health     # FastAPI
curl.exe -s http://localhost:8087/health     # Catalog API
curl.exe -s http://localhost:8083/connectors # Debezium connectors
```

### 2. Common Failure Signatures
- **Polaris / S3 errors**: verify `polaris-init` exited `0` (`docker compose logs polaris-init`). Re-run idempotently: `docker compose up polaris-init`. Check `S3_ACCESS_KEY`/`S3_SECRET_KEY` and `POLARIS_ROOT_CLIENT_ID`/`SECRET` match across `.env` and containers.
- **Debezium / Bronze empty**: check `docker compose logs connect-init` (HTTP status + `POSTGRES_PASSWORD` templating) and `curl.exe -s http://localhost:8083/connectors/<name>/status`.
- **Spark job failure / OOM**: `docker compose logs --tail 200 airflow` + `docker compose logs --tail 200 spark-worker`. Verify `SPARK_WORKER_MEMORY >= 2g` when `SPARK_EXECUTOR_MEMORY=1500m`.
- **DQ gate failed (`dq_bronze` / `dq_silver` / `dq_gold`)**: query latest failures in Trino:
  ```powershell
  docker compose exec trino trino --catalog lakehouse --schema monitoring --execute "SELECT layer, table_name, check_name, violation_pct, details FROM data_quality_log WHERE NOT passed ORDER BY checked_at DESC LIMIT 20"
  ```
- **dbt build failed**: inspect `airflow` task log for the failing model/test (`unknown_member_ratio`, `unique`, `not_null`, `relationships`).
- **Portal 401 / CORS / missing edges**: if `API_KEY` is set in `.env`, recreate `portal`, `fastapi`, and `catalog-api` (`docker compose --profile apps up -d --force-recreate portal fastapi catalog-api`) so nginx injects `X-API-Key`.

### 3. Rules
- Never print secrets from `.env`.
- Never run `docker compose down -v` without explicit user approval.
