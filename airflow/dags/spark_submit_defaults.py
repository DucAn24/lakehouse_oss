"""
Shared defaults for SparkSubmitOperator tasks in this data-lakehouse.

All Spark jobs need the same Iceberg / Kafka / S3 JARs and the same credentials
forwarded from Airflow env vars.  Keep
everything here so the DAG file stays readable.
"""

from __future__ import annotations

import os
import socket

# ---------------------------------------------------------------------------
# Spark packages required by every job (keep in sync with spark/Dockerfile + airflow/Dockerfile)
# ---------------------------------------------------------------------------
ICEBERG_VERSION = "1.11.0"
SPARK_PACKAGES = ",".join(
    [
        f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION}",
        f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4",
        # JDBC driver for direct database ingestion (jobs/bronze/jdbc_to_bronze.py)
        "org.postgresql:postgresql:42.7.4",
        # S3A: Iceberg's remove_orphan_files lists table locations through Hadoop FileSystem
        "org.apache.hadoop:hadoop-aws:3.4.1",
    ]
)

# ---------------------------------------------------------------------------
# Job locations (spark/app is bind-mounted at SPARK_APP_DIR)
#   common/            shared package, imported as `common.*` via PYTHONPATH
#   jobs/<layer>/...   one spark-submit entry point per table (gold tables are dbt models, see gold_tasks.py)
# ---------------------------------------------------------------------------
SPARK_APP_DIR = "/opt/spark/app"
JOBS_DIR = f"{SPARK_APP_DIR}/jobs"
BRONZE_JOBS = f"{JOBS_DIR}/bronze"
SILVER_JOBS = f"{JOBS_DIR}/silver"
OPS_JOBS = f"{JOBS_DIR}/ops"

# ---------------------------------------------------------------------------
# Spark conf overrides applied to every submit. The Iceberg catalog itself (`lakehouse` →
# Polaris REST) is configured by common.config.create_spark_session from the env vars below.
# ---------------------------------------------------------------------------
SPARK_CONF = {
    "spark.driver.host": socket.gethostbyname(socket.gethostname()),
    "spark.driver.memory": os.environ.get("SPARK_DRIVER_MEMORY", "384m"),
    "spark.executor.memory": os.environ.get("SPARK_EXECUTOR_MEMORY", "1024m"),
    "spark.driver.maxResultSize": os.environ.get("SPARK_DRIVER_MAX_RESULT_SIZE", "128m"),
    "spark.sql.shuffle.partitions": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
    "spark.memory.fraction": os.environ.get("SPARK_MEMORY_FRACTION", "0.6"),
    "spark.ui.enabled": os.environ.get("SPARK_UI_ENABLED", "false"),
    "spark.driver.extraJavaOptions": "-XX:+UseG1GC -XX:+UseStringDeduplication",
    "spark.executor.extraJavaOptions": "-XX:+UseG1GC -XX:+UseStringDeduplication",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.parquet.datetimeRebaseModeInWrite": "CORRECTED",
    "spark.sql.parquet.int96RebaseModeInWrite": "CORRECTED",
    "spark.sql.ansi.enabled": "false",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64m",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
    # PyIceberg/PyArrow writes Parquet v2 RLE-encoded booleans unsupported by Iceberg's vectorized reader
    "spark.sql.iceberg.vectorization.enabled": "false",
}

# ---------------------------------------------------------------------------
# Non-secret env vars forwarded into every spark-submit process.
# Secrets (AWS_SECRET_ACCESS_KEY, POLARIS_CLIENT_SECRET, POSTGRES_PASSWORD,
# JDBC_*) are inherited directly at runtime from the Airflow container
# environment by SparkSubmitHook (os.environ.copy()), keeping plaintext
# credentials out of serialized DAG metadata in Postgres.
# ---------------------------------------------------------------------------
SPARK_ENV_VARS = {
    "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "admin"),
    "S3_ENDPOINT": os.environ.get("S3_ENDPOINT", "http://s3:8333"),
    "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
    "POLARIS_URI": os.environ.get("POLARIS_URI", "http://polaris:8181/api/catalog"),
    "POLARIS_CLIENT_ID": os.environ.get("POLARIS_CLIENT_ID", "root"),
    "ICEBERG_CATALOG": os.environ.get("ICEBERG_CATALOG", "lakehouse"),
    "TRINO_HOST": os.environ.get("TRINO_HOST", "trino"),
    "TRINO_PORT": os.environ.get("TRINO_PORT", "8080"),
    "TRINO_USER": os.environ.get("TRINO_USER", "admin"),
    "KAFKA_BROKER": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    "SPARK_SHUFFLE_PARTITIONS": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
    "POSTGRES_USER": os.environ.get("POSTGRES_USER", "postgres"),
    "POSTGRES_DB": os.environ.get("POSTGRES_DB", "orders"),
    # Makes the `common` package importable by the driver. Jobs use no Python UDFs, so
    # executors never import project code; ship common/ via --py-files if that changes.
    "PYTHONPATH": SPARK_APP_DIR,
}

# ---------------------------------------------------------------------------
# Master URL  (Airflow and Spark must share the same Docker network)
# ---------------------------------------------------------------------------
SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")

# ---------------------------------------------------------------------------
# DuckDB + PyIceberg venv (low-cost alternative to Spark for silver & DQ tasks)
# ---------------------------------------------------------------------------
DUCKDB_PYTHON = "/opt/duckdb-venv/bin/python"
PROCESSING_ENGINES = ("spark", "duckdb")


def processing_engine() -> str:
    """Global processing engine from PROCESSING_ENGINE env (default: 'spark')."""
    raw = os.environ.get("PROCESSING_ENGINE", "spark")
    engine = raw.strip().lower()
    if engine not in PROCESSING_ENGINES:
        raise ValueError(f"Invalid PROCESSING_ENGINE {raw!r}; expected one of {list(PROCESSING_ENGINES)}")
    return engine


def duckdb_bash_env() -> dict[str, str]:
    """Non-secret env vars for DuckDB BashOperator tasks.

    Secrets (AWS_SECRET_ACCESS_KEY, POLARIS_CLIENT_SECRET) are inherited at runtime from the
    Airflow container env via ``append_env=True``, keeping credentials out of DAG metadata.
    """
    return {
        "PYTHONPATH": SPARK_APP_DIR,
        "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "admin"),
        "S3_ENDPOINT": os.environ.get("S3_ENDPOINT", "http://s3:8333"),
        "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
        "POLARIS_URI": os.environ.get("POLARIS_URI", "http://polaris:8181/api/catalog"),
        "POLARIS_CLIENT_ID": os.environ.get("POLARIS_CLIENT_ID", "root"),
        "ICEBERG_CATALOG": os.environ.get("ICEBERG_CATALOG", "lakehouse"),
        "DUCKDB_MEMORY_LIMIT": os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB"),
        "DUCKDB_THREADS": os.environ.get("DUCKDB_THREADS", "2"),
    }


def common_kwargs(app_name: str, application: str, **extra) -> dict:
    """
    Return a dict of SparkSubmitOperator kwargs shared by all tasks.

    Usage:
        SparkSubmitOperator(
            task_id="...",
            **common_kwargs("MyApp", f"{SILVER_JOBS}/run_silver.py", application_args=["--table", "olist_orders"]),
        )
    """
    return {
        "name": app_name,
        "application": application,
        "conn_id": "spark_default",
        "packages": SPARK_PACKAGES,
        "conf": SPARK_CONF,
        "env_vars": SPARK_ENV_VARS,
        "verbose": False,
        **extra,
    }


def dq_kwargs(layer: str, source: str | None = None, **extra) -> dict:
    """SparkSubmitOperator kwargs for the data quality gate of one layer (bronze | silver | gold).

    The job exits non-zero when a check fails, so the task fails and blocks downstream layers.
    `source` (bronze only: kafka | jdbc) restricts the gate to the tables of one ingestion type.
    """
    return common_kwargs(
        f"DQ_{layer.capitalize()}" + (f"_{source.capitalize()}" if source else ""),
        f"{OPS_JOBS}/data_quality.py",
        application_args=["--layer", layer] + (["--source", source] if source else []),
        **extra,
    )


def build_dq_task(layer: str, source: str | None = None, task_id: str | None = None, **extra):
    """Build a layer DQ gate task using the configured PROCESSING_ENGINE (spark | duckdb)."""
    tid = task_id or f"dq_{layer}"
    if processing_engine() == "duckdb":
        from airflow.providers.standard.operators.bash import BashOperator

        source_arg = f" --source {source}" if source else ""
        return BashOperator(
            task_id=tid,
            bash_command=f"{DUCKDB_PYTHON} {OPS_JOBS}/data_quality.py --engine duckdb --layer {layer}{source_arg}",
            env=duckdb_bash_env(),
            append_env=True,
            **extra,
        )

    from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

    return SparkSubmitOperator(task_id=tid, **dq_kwargs(layer, source=source, **extra))
