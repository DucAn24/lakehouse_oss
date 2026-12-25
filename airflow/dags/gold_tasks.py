"""dbt task of the gold DAGs: `dbt build` runs every gold model on Spark or DuckDB + PyIceberg.

Engine selection follows ``PROCESSING_ENGINE`` (``spark`` default | ``duckdb``), with an optional
``GOLD_PROCESSING_ENGINE`` override (or explicit ``engine=`` argument).

Both targets commit Iceberg v2 snapshots directly to the shared Polaris catalog (`lakehouse`) so
Trino and Spark query gold tables immediately with no registration step. dbt lives in its own venv
in the airflow image because dbt-core's pins clash with Airflow's constraints.
Don't name this module dbt_*: dbt imports every top-level dbt_* module it can find as a plugin.
"""

from __future__ import annotations

import os

from airflow.providers.standard.operators.bash import BashOperator

from spark_submit_defaults import (
    PROCESSING_ENGINES,
    SPARK_APP_DIR,
    SPARK_CONF,
    SPARK_MASTER,
    SPARK_PACKAGES,
    processing_engine,
)

DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/opt/dbt-venv/bin/dbt"
DBT_PYTHON = "/opt/dbt-venv/bin/python"


def gold_engine(engine: str | None = None) -> str:
    """Resolve Gold dbt engine: explicit arg > GOLD_PROCESSING_ENGINE env > PROCESSING_ENGINE ('spark')."""
    raw = engine if engine is not None else os.environ.get("GOLD_PROCESSING_ENGINE")
    if raw is None or not raw.strip():
        return processing_engine()
    resolved = raw.strip().lower()
    if resolved not in PROCESSING_ENGINES:
        raise ValueError(f"Invalid GOLD_PROCESSING_ENGINE {raw!r}; expected one of {list(PROCESSING_ENGINES)}")
    return resolved


def _spark_submit_args() -> str:
    """PYSPARK_SUBMIT_ARGS for dbt-spark session mode so the driver connects to spark-master with cached Iceberg JARs."""
    driver_host = SPARK_CONF["spark.driver.host"]
    driver_mem = SPARK_CONF["spark.driver.memory"]
    exec_mem = SPARK_CONF["spark.executor.memory"]
    max_result = SPARK_CONF["spark.driver.maxResultSize"]
    java_opts = SPARK_CONF["spark.driver.extraJavaOptions"]
    return (
        f"--master {SPARK_MASTER} "
        "--name LakehouseDbtGold "
        f"--packages {SPARK_PACKAGES} "
        f"--driver-memory {driver_mem} "
        f"--executor-memory {exec_mem} "
        f"--conf spark.driver.host={driver_host} "
        f"--conf spark.driver.maxResultSize={max_result} "
        "--conf spark.ui.enabled=false "
        "--conf spark.serializer=org.apache.spark.serializer.KryoSerializer "
        f'--conf "spark.driver.extraJavaOptions={java_opts}" '
        f'--conf "spark.executor.extraJavaOptions={java_opts}" '
        "pyspark-shell"
    )


def _dbt_env(eff_engine: str) -> dict[str, str]:
    """Non-secret env vars for dbt-spark / dbt-duckdb (secrets inherit from container env via append_env=True)."""
    base = {
        "PYTHONPATH": SPARK_APP_DIR,
        "PROCESSING_ENGINE": eff_engine,
        "DBT_TARGET_PATH": "/tmp/dbt/target",
        "DBT_LOG_PATH": "/tmp/dbt/logs",
        "ICEBERG_CATALOG": os.environ.get("ICEBERG_CATALOG", "lakehouse"),
        "POLARIS_URI": os.environ.get("POLARIS_URI", "http://polaris:8181/api/catalog"),
        "POLARIS_CLIENT_ID": os.environ.get("POLARIS_CLIENT_ID", "root"),
        "S3_ENDPOINT": os.environ.get("S3_ENDPOINT", "http://s3:8333"),
        "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "admin"),
        "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
        "DBT_THREADS": os.environ.get("DBT_THREADS", "1"),
    }
    if eff_engine == "spark":
        return {
            **base,
            "SPARK_MASTER_URL": SPARK_MASTER,
            "SPARK_SHUFFLE_PARTITIONS": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
            "DBT_SPARK_WAREHOUSE": "/tmp/dbt/spark-warehouse",
            "PYSPARK_DRIVER_PYTHON": DBT_PYTHON,
            "PYSPARK_PYTHON": "python3",
            "PYSPARK_SUBMIT_ARGS": _spark_submit_args(),
        }
    return {
        **base,
        "DBT_EXTERNAL_ROOT": "/tmp/dbt/external",
        "DUCKDB_MEMORY_LIMIT": os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB"),
    }


def dbt_build(task_id: str = "dbt_build", engine: str | None = None) -> BashOperator:
    """Build the gold layer with dbt (`spark` or `duckdb` target); fails if a model or data test fails."""
    eff_engine = gold_engine(engine)
    if eff_engine == "spark":
        # Stop the active SparkSession in `finally` so spark-worker cores release before dq_gold starts.
        runner = (
            "import sys; "
            "from dbt.cli.main import dbtRunner; "
            "from pyspark.sql import SparkSession; "
            "res = None\n"
            "try:\n"
            "    res = dbtRunner().invoke(sys.argv[1:])\n"
            "finally:\n"
            "    s = SparkSession.getActiveSession()\n"
            "    if s is not None:\n"
            "        s.stop()\n"
            "sys.exit(0 if (res and res.success) else 1)"
        )
        bash_command = (
            f"{DBT_PYTHON} -c '{runner}' "
            f"build --target spark --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        )
    else:
        bash_command = (
            f"{DBT_BIN} build --target duckdb --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        )

    return BashOperator(
        task_id=task_id,
        bash_command=bash_command,
        env=_dbt_env(eff_engine),
        append_env=True,
    )
