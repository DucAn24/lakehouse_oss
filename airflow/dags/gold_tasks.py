"""dbt task of the gold DAGs: `dbt build` runs every gold model on DuckDB + PyIceberg in dependency order.

The dbt project (repo `dbt/`) is bind-mounted at DBT_PROJECT_DIR and commits Iceberg v2 snapshots
directly to the shared Polaris catalog (`lakehouse`) so Trino serves gold queries immediately with
no registration step. dbt lives in its own venv in the airflow image because dbt-core's pins clash
with Airflow's constraints.
Don't name this module dbt_*: dbt imports every top-level dbt_* module it can find as a plugin.
"""

from __future__ import annotations

import os

from airflow.providers.standard.operators.bash import BashOperator

from spark_submit_defaults import SPARK_APP_DIR

DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/opt/dbt-venv/bin/dbt"


def _dbt_env() -> dict[str, str]:
    """Non-secret env vars for dbt-duckdb + PyIceberg (secrets inherit from container env via append_env=True)."""
    return {
        "PYTHONPATH": SPARK_APP_DIR,
        "DBT_TARGET_PATH": "/tmp/dbt/target",
        "DBT_LOG_PATH": "/tmp/dbt/logs",
        "DBT_EXTERNAL_ROOT": "/tmp/dbt/external",
        "ICEBERG_CATALOG": os.environ.get("ICEBERG_CATALOG", "lakehouse"),
        "POLARIS_URI": os.environ.get("POLARIS_URI", "http://polaris:8181/api/catalog"),
        "POLARIS_CLIENT_ID": os.environ.get("POLARIS_CLIENT_ID", "root"),
        "S3_ENDPOINT": os.environ.get("S3_ENDPOINT", "http://s3:8333"),
        "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "admin"),
        "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
        "DUCKDB_MEMORY_LIMIT": os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB"),
        "DUCKDB_THREADS": os.environ.get("DUCKDB_THREADS", "1"),
    }


def dbt_build(task_id: str = "dbt_build") -> BashOperator:
    """Build the gold layer with dbt-duckdb + PyIceberg; fails if a model or data test fails."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{DBT_BIN} build --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}",
        env=_dbt_env(),
        append_env=True,
    )
