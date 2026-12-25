"""
lakehouse_etl_pipeline
======================
Full medallion ETL pipeline for the e-commerce data lakehouse (Olist + Clickstream).

Stage 1 – Kafka / JDBC → Bronze
    Reads all Debezium CDC topics declared in ``spark/app/metadata/bronze/*.yml`` and writes
    Iceberg tables (Polaris catalog `lakehouse`, data on S3 / SeaweedFS); then, if any bronze YAML
    has a ``source: {jdbc: ...}``, loads those tables straight from the database (full /
    incremental / period, ``jobs/bronze/jdbc_to_bronze.py``).

Stage 2 – Bronze → Silver  (runs after the Bronze quality gate)
    Dynamically generates one task per enabled table in ``spark/app/metadata/silver/*.yml``
    using the generic ``jobs/silver/run_silver.py`` engine.

Stage 3 – Silver → Gold  (runs after the Silver quality gate)
    `dbt build` (repo `dbt/`) builds the dimension and fact tables on Spark (`dbt-spark`) or
    DuckDB + PyIceberg (`dbt-duckdb`) matching `PROCESSING_ENGINE`, running their tests and
    writing Iceberg v2 snapshots to Polaris (Trino serves queries).

Each Spark job is submitted to the standalone spark-master via
SparkSubmitOperator. Airflow must be on the same Docker network
('data-network') as the Spark cluster.

Connections required in Airflow UI (Admin → Connections):
  - conn_id: spark_default
    conn_type: Spark
    host: spark://spark-master
    port: 7077
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import TaskGroup

from alerting import notify_failure
from bronze_tasks import build_bronze_ingestion_tasks
from gold_tasks import dbt_build
from silver_tasks import build_silver_tasks
from spark_submit_defaults import OPS_JOBS, build_dq_task, common_kwargs

# ---------------------------------------------------------------------------
# Default task arguments
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_failure,
}


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="lakehouse_etl_pipeline",
    description="Kafka / JDBC → Bronze → Silver → Gold medallion ETL (Olist + Clickstream)",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "spark", "dbt", "etl", "medallion"],
    doc_md=__doc__,
) as dag:
    # =========================================================================
    # Stage 1: Kafka / JDBC → Bronze
    # =========================================================================
    with TaskGroup("bronze_ingestion") as bronze_group:
        ingestion_tasks = build_bronze_ingestion_tasks()

        dq_bronze = build_dq_task("bronze")

        ingestion_tasks[-1] >> dq_bronze

    # =========================================================================
    # Stage 2: Bronze → Silver  (tasks generated dynamically from metadata/silver/*.yml)
    # =========================================================================
    with TaskGroup("bronze_to_silver") as silver_group:
        silver_tasks = build_silver_tasks()

        dq_silver = build_dq_task("silver")

        silver_tasks[-1] >> dq_silver

    # =========================================================================
    # Stage 3: Silver → Gold  (dbt on Spark or DuckDB + PyIceberg, repo `dbt/`)
    # =========================================================================
    with TaskGroup("silver_to_gold") as gold_group:
        dbt_build_gold = dbt_build()

        dq_gold = build_dq_task("gold")

        dbt_build_gold >> dq_gold

    # =========================================================================
    # Cross-group dependencies
    # =========================================================================
    dq_bronze >> silver_tasks[0]
    dq_silver >> dbt_build_gold

    # =========================================================================
    # Stage 4: Iceberg maintenance (expire snapshots, remove orphan files) — frees S3 space
    # =========================================================================
    maintain_iceberg_tables = SparkSubmitOperator(
        task_id="maintain_iceberg_tables",
        **common_kwargs(
            "LakehouseMaintenance",
            f"{OPS_JOBS}/maintain_tables.py",
        ),
    )

    gold_group >> maintain_iceberg_tables
