# lakehouse_docker

Docker Compose lakehouse: Postgres CDC (Debezium/Kafka) and Olist/clickstream data → bronze → silver (Spark) → gold (dbt on Trino), all on Apache Iceberg tables in one Apache Polaris catalog over SeaweedFS (S3). Orchestrated by Airflow, monitored with Grafana. Host is Windows: use PowerShell and `curl.exe`; run compose commands from the repo root.

## Stack

- `docker-compose.yml` defines everything. Service names double as hostnames in code: `postgres`, `kafka`, `connect`, `trino`, `spark-master`, `airflow`, `s3`, `polaris`.
- Core stack by default; `--profile apps` adds grafana, kafka-ui, fastapi, catalog-api, portal, polaris-console (:8088, built from apache/polaris-tools at a pinned commit).
- **Object storage**: SeaweedFS (`weed mini`, service `s3`, S3 API `http://s3:8333`, admin UI :23646). Keys `S3_ACCESS_KEY/S3_SECRET_KEY` in `.env`; bucket `lakehouse` is created from `S3_BUCKET` at startup. Clients only see a generic S3 endpoint + `AWS_*` keys, so swapping the backend touches the `s3` service and `tests/iceberg_lake.py` only.
- **Table format + catalog**: Apache Iceberg (spec v2) in one Polaris REST catalog `lakehouse` (service `polaris`, :8181; metadata in Postgres db `polaris`), shared by Spark, Trino/dbt, catalog-api (PyIceberg) and host clients (`examples/`: DuckDB, PyIceberg). The Trino catalog is also named `lakehouse` (`trino/catalog/lakehouse.properties`), so `lakehouse.<layer>.<table>` works in every engine; there is no registration step.
- **Versions**: Spark 4.0.4 with `iceberg-spark-runtime-4.0_2.13` + `iceberg-aws-bundle` 1.11.0 + `org.postgresql:postgresql:42.7.4` (for direct JDBC ingestion). The package list lives in `spark/Dockerfile`, `airflow/Dockerfile` and `spark_submit_defaults.py`: keep the three in sync.
- **Polaris setup**: `polaris-db-init` → `polaris-bootstrap` (root principal from `POLARIS_ROOT_CLIENT_ID/SECRET`) → `polaris` → `polaris-init` (`polaris/init.sh`, idempotent: catalog on `s3://lakehouse/`, grant, namespaces bronze/silver/gold/monitoring; the tests run it too). No credential vending (`stsUnavailable`, only `endpointInternal` set): every client uses its own S3 keys and endpoint.

## Working conventions

- **Code is bind-mounted** (`spark/app`, `airflow/dags`, `dbt/`, `api/`, `catalog-api/`): edits apply without rebuild. Only Dockerfile / `requirements.txt` / `portal/` changes need `docker compose build <svc>` (or `docker compose --profile apps build portal`).
- **Git workflow**:
  - Never work or commit directly on `dev` or `master`. Before starting any new feature, bugfix, or task, always create a new branch from up-to-date `dev` (`git checkout -b <type>/<short-kebab-description>`).
  - Use branch prefixes matching the work: `feat/`, `fix/`, `refactor/`, `perf/`, `docs/`, `chore/`, `test/`.
  - Write Conventional Commits (`feat: ...`, `fix: ...`, `refactor: ...`, `perf: ...`, `docs: ...`, `chore: ...`, `test: ...`) and keep changes scoped to the task.
  - Never force-push to `dev` or `master`; verify changes and open a PR targeting `dev`.
- Secrets live in `.env` (gitignored); `.env.example` must keep placeholders (`MIMO_API_KEY=YOUR_MIMO_API_KEY`). Debezium `connectors/*.json` template `${POSTGRES_USER/PASSWORD/DB}` via `register-connectors.sh`.
- Ops scripts are in root `scripts/`: `seed-data.ps1` (reads `POSTGRES_USER/DB` from `.env`), `register-connectors.ps1`. Postgres seed SQL: `postgres/sql/`.

## Spark (`spark/app`, on `PYTHONPATH`)

- **Metadata-driven Bronze & Silver (`spark/app/metadata/`)**: one YAML file per table under `metadata/bronze/<table>.yml` and `metadata/silver/<table>.yml`, plus shared value maps under `metadata/reference/<name>.yml` and JDBC connections under `metadata/connections.yml`. These files are the single source of truth for:
  - the table registry (`common/tables.py`: `BRONZE_TOPICS`, `SILVER_KEYS`, `TABLES`)
  - Debezium Kafka payload schemas (`jobs/bronze/kafka_to_bronze.py`, `source: {topic: ...}`)
  - direct SQL database JDBC ingestion (`jobs/bronze/jdbc_to_bronze.py`, `common/jdbc.py`, `source: {jdbc: {connection, table | query}}`) with `load.mode` in `full` | `incremental` | `period`, writing the same Debezium bronze layout so silver/DQ/lineage work unchanged
  - silver transformations (`common/engine.py`, executed via `jobs/silver/run_silver.py --table <table>`)
  - bronze/silver DQ rules (`common/quality.py`)
  - dynamically generated Airflow bronze/silver tasks (`airflow/dags/bronze_tasks.py`, `airflow/dags/silver_tasks.py`, standalone `lakehouse_jdbc_ingestion` DAG)
  - catalog-api registry and bronze→silver lineage (`catalog-api/core/{metadata,lineage}.py`)
- **Standard technical metadata columns**:
  - Bronze (`BRONZE_METADATA_COLUMNS`): `_source_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_ingested_at`, `_batch_id`.
  - Silver (`SILVER_METADATA_COLUMNS`): `processed_at`, `_source_table`, `_cdc_op`, `_cdc_ts_ms`, `_record_hash`, `_batch_id` (excluded from MERGE change detection in `common/writers.py` so no-op reruns preserve original timestamps/batches).
- `common/` shared package:
  - `connections/` (OOP `SourceConnection`, `JdbcConnection`, `PostgresConnection`, `MySqlConnection`, `SqlServerConnection`, `KafkaConnection`, `ConnectionRegistry`)
  - `quality/` (OOP `QualityCheck` subclasses under `checks/`, `TableValidator`, `QualityRunner`, layer suites in `suites.py`)
  - `transforms/` (OOP `ColumnTransform` under `column/`, `DataFrameTransform` under `dataframe/`, `TransformPipeline`)
  - `metadata` (YAML loader + validator, pure Python/PyYAML), `engine` (generic Bronze Kafka/JDBC parser + Silver runner), `jdbc` (direct SQL JDBC ingestion: `full` / `incremental` / `period`), `enrichments` (Python hooks for `custom_transform:`, e.g. `add_geolocation`), `config`, `tables`, `writers`, `catalog`, `metrics`.
- Import shared code as `from common.x import y`. Tables are always addressed by identifier (`spark.table(...)`, `writeTo(...)`), never by path.
- `jobs/bronze/kafka_to_bronze.py` reads all enabled Kafka bronze YAMLs and records overwrite metrics to `lakehouse.monitoring.pipeline_metrics`.
- `jobs/bronze/jdbc_to_bronze.py` reads all enabled JDBC bronze YAMLs (`--table`, `--mode full|incremental|period`, `--start`, `--end`) and records `overwrite` / `append` / `overwrite_window` metrics to `lakehouse.monitoring.pipeline_metrics`.
- `jobs/silver/run_silver.py` runs one (`--table <name>`) or all enabled silver YAMLs using `upsert_with_metrics` (SQL MERGE with insert/update/delete counts and Iceberg changelog view via `read_changes`).
- `jobs/ops/`: `data_quality.py --layer … [--source kafka|jdbc]`; `maintain_tables.py` (Iceberg `expire_snapshots` / `remove_orphan_files` / `rewrite_manifests` on every table; task `maintain_iceberg_tables`); `show_customers.py` is ad-hoc, not run by Airflow.
- `lakehouse.monitoring.pipeline_metrics` (bronze + silver + gold) + `data_quality_log` feed the Grafana *Pipeline Monitoring* dashboard/alerts.
- No Python UDFs today, so executors never import project code; if you add one, ship `common/` with `--py-files`.

**New bronze/silver table**: add `spark/app/metadata/bronze/<table>.yml` and/or `spark/app/metadata/silver/<table>.yml` (with keys, columns, filters, optional `lookup:`/`custom_transform:`, derived columns, and `quality.rules`); add a bronze fixture to `tests/bronze_fixtures.py`. Registry, DQ, Airflow tasks, and catalog-api lineage update automatically.

## Gold (dbt on Spark or DuckDB + PyIceberg, `dbt/`)

Dual-engine dbt (`dbt-spark` + `dbt-duckdb` + `pyiceberg[pyarrow]`), pins in `dbt/requirements.txt`, installed in `/opt/dbt-venv` in the airflow image (with `/opt/spark/python` linked via `spark.pth`). Selected by `PROCESSING_ENGINE=spark|duckdb` (optional `GOLD_PROCESSING_ENGINE` override) or `--target spark|duckdb`.

- `models/{dimensions,facts}/<table>.sql`, file name = gold table name; sources = `silver.*` (`models/sources.yml`, resolved in `lakehouse` via `target.database` on DuckDB and `spark.sql.defaultCatalog` on Spark). Tests + docs in `_dimensions.yml` / `_facts.yml`; custom generic tests in `tests/generic/` (`unknown_member_ratio` = the 5 % unknown-FK tolerance).
- Every model starts with `{{ config(properties=gold_properties()) }}` (Iceberg `format-version = 2`, `zstd`; Polaris places the table under `s3://lakehouse/gold/`). `dbt-spark` materializes as `table` (`USING iceberg`, `CREATE OR REPLACE TABLE`); `dbt-duckdb` materializes as `external` via `common.dbt_iceberg_plugin`. Trino and Spark read gold directly from the shared catalog.
- Surrogate keys: `hash_key([...])` (first 15 hex chars of MD5 → deterministic non-negative 60-bit BIGINT, identical across Spark and DuckDB); each dimension has an UNKNOWN member `-1`, facts `coalesce(..., -1)`. Date keys: `date_key(ts)` → yyyyMMdd.
- DAG: `dbt_build` (`airflow/dags/gold_tasks.py`, `dbt build --target <spark|duckdb>` = models + tests) → `dq_gold` (→ `maintain_iceberg_tables` in the full pipeline). The `on-run-end` hook `record_run_metrics` writes each model run to `monitoring.pipeline_metrics`.

**New gold table**: add the model (+ tests in the yml); add it to `common/tables.py` and the rules in `get_gold_checks()` (`scripts/check_spark_layout.py` compares models vs registry).

## Apps (`api/`, `catalog-api/`, `portal/`, `--profile apps`)

- **Chatbot, SQL & Dashboard API (`api/`)**: unauthenticated `GET /health`; all other routes enforce `X-API-Key` when `API_KEY` is set, plus HS256 JWT user authentication + 3-role RBAC (`admin`, `analyst`, `viewer`) backed by Postgres DB `portal` (`portal_users`, seeded from `PORTAL_ADMIN_USER/PASSWORD`) whenever `PORTAL_JWT_SECRET` is set (empty `PORTAL_JWT_SECRET` falls back to synthetic dev admin). Dynamic SQL templates (`/api/v1/{name}`) wrap `base_sql` as a subquery before applying filters; Gold star-schema BI endpoints (`/dashboard/{filters,olist,clickstream}`, `core/dashboard.py`) run concurrent Trino queries across all 14 `lakehouse.gold.*` models.
  - The chatbot schema prompt is built at runtime by `core/schema_context.py` (Trino `DESCRIBE` + descriptions/FKs from `dbt/models/*.yml`, mounted read-only at `/dbt/models`; cached 10 min), so a new gold model needs no prompt edit.
  - `run_select_query` validates with `EXPLAIN (TYPE VALIDATE)` and returns Trino's error plus the real columns so the model can self-correct (3 failures per request, then it stops); for `viewer` users, `gold_only_query_scope` restricts `execute_raw_query` to `lakehouse.gold.*`.
  - `/chat` returns `queries` (sql, rows, chart hint from `core/charts.py`) next to the text; the UI renders SQL/chart/table from them.
- **Catalog API (`catalog-api/`)**: PyIceberg + Trino metadata service (`GET /health` open, rest protected by `API_KEY` + `PORTAL_JWT_SECRET` RBAC restricting `viewer` to `gold` only and blocking `POST /cache/invalidate`). Reads `total-records` from Iceberg snapshot summaries for bronze/silver/gold row counts; builds lineage from `_BRONZE_TOPICS`, `_BRONZE_TO_SILVER_LOOKUPS`, and dbt `ref()`/`source()`.
- **Portal (`portal/`)**: React/Vite SPA served by nginx. Nginx injects `X-API-Key` from `API_KEY` via template (`NGINX_ENVSUBST_FILTER="^API_KEY$"`) so the key never reaches browser JS, and forwards `/api/auth/` to `fastapi`. Includes JWT login (`/login`), role-guarded routes, admin User Management (`/admin/users`), interactive Gold Layer BI Dashboard (`DashboardPage.jsx`, Chart.js over `lakehouse.gold.*` with cross-filters and SQL drill-downs), backend column search, SQL Editor (persistent history, limit selector, pagination, CSV export), Iceberg snapshot time-travel links (`FOR VERSION AS OF`), and LakeBot (`marked` safe markdown + Chart.js).

## Verify

```bash
docker compose --env-file .env.example config -q
docker compose --env-file .env.example --profile apps config -q
ruff check api/ airflow/dags/ spark/app/ scripts/ catalog-api/ tests/
python scripts/check_spark_layout.py   # imports, DAG job paths, table registry vs DQ rules
find spark/app catalog-api -name '*.py' -exec python -m py_compile {} +
pip install -r tests/requirements.txt && python -m pytest tests   # needs JDK 17+ (Spark) and Docker (dbt gold); those tests skip otherwise
```

## Tests (`tests/`)

- Registry/layout (no Spark), `common/` units, DQ rules, alerting, `api/` (`test_api.py`), `catalog-api/` (`test_catalog_api.py`), monitoring assets, DAG structure (skipped without Airflow).
- End-to-end (`test_pipeline_e2e.py`): tiny Debezium bronze fixtures in `bronze_fixtures.py` → every silver job → `dbt build` of gold → DQ gates. Runs on a local Spark session (real `create_spark_session`) against throwaway Polaris + SeaweedFS containers, with Trino added on demand for dbt (`iceberg_lake.py`, runs `polaris/init.sh`). Spark and Trino share the catalog, nothing is copied.
- Without Docker, Spark tests use a file-based Iceberg catalog in a temp dir (`ICEBERG_CATALOG_TYPE=hadoop`) and gold tests skip. In a container, set `LAKE_HOST=host.docker.internal`.
- New table → add a fixture to `bronze_fixtures.py` (the e2e test fails if a bronze table has none).
