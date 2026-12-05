---
name: stack-ops
description: Start, stop, rebuild, seed, and inspect the Docker Compose lakehouse stack and its services.
---

PowerShell, repo root:

- Core stack: `docker compose up -d`; with apps: `docker compose --profile apps up -d`
- Status: `docker compose ps`; logs: `docker compose logs -f --tail=100 <svc>`
- Rebuild one service (Dockerfile / `requirements.txt` / `portal/` changes): `docker compose --profile apps build <svc>; docker compose --profile apps up -d <svc>`
- Restart after config/`.env` change: `docker compose --profile apps up -d --force-recreate <svc>`
- Seed Postgres (reads `POSTGRES_USER`/`POSTGRES_DB` from `.env`, `DATASET_DIR` defaults to `./dataset`): `.\scripts\seed-data.ps1`; register Debezium connectors (templates `POSTGRES_*` from `.env`): `.\scripts\register-connectors.ps1`
- Trino shell: `docker compose exec trino trino`
- Service names: postgres, s3 (SeaweedFS), kafka, connect (+ connect-init), polaris (+ one-shot polaris-db-init, polaris-bootstrap, polaris-init), trino, spark-master, spark-worker, airflow; apps: grafana, kafka-ui, fastapi, catalog-api, portal, polaris-console.
- Health checks: `curl.exe -s localhost:8182/q/health` (Polaris), `curl.exe -s localhost:8000/health` (FastAPI), `curl.exe -s localhost:8087/health` (Catalog API); re-run catalog/namespace setup (idempotent): `docker compose up polaris-init`.

Order for a fresh start: up -d → seed-data → register-connectors → trigger the DAG. Do not run `docker compose down -v` without asking (deletes data volumes).
