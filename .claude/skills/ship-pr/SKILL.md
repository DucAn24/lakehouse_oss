---
name: ship-pr
description: Pre-commit and PR readiness checklist: secret scan, full static/unit verification, rebuild hints, and clean change summary.
---

Run before committing or opening a PR:

1. **Inspect diff & guard secrets**:
   ```powershell
   git status --short
   git diff --stat
   ```
   - Confirm `.env` is NOT staged/tracked.
   - Confirm `.env.example` keeps placeholders (`YOUR_*`) and `connectors/*.json` uses `${POSTGRES_*}` (no hardcoded passwords).

2. **Run verification checks** (same as CI):
   ```powershell
   docker compose --env-file .env.example config -q
   docker compose --env-file .env.example --profile apps config -q
   ruff check api/ airflow/dags/ spark/app/ scripts/ catalog-api/ tests/
   python scripts/check_spark_layout.py
   python -m pytest tests/test_api.py tests/test_catalog_api.py tests/test_registry.py tests/test_monitoring_assets.py tests/test_alerting.py -q
   ```
   - If Spark/dbt code changed and JDK 17+ / Docker are available, also run `python -m pytest tests -x -q`.

3. **Flag required rebuilds** in the PR/commit notes:
   - `spark/Dockerfile`, `airflow/Dockerfile`, `api/Dockerfile`, `catalog-api/Dockerfile`, `requirements.txt`, or anything under `portal/` → note `docker compose --profile apps build <svc>`.
   - Bind-mounted Python/dbt edits need no rebuild.
