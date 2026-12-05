"""
lakehouse_bronze_ingestion
==========================
Standalone Bronze DAG for the lakehouse (Olist + Clickstream).

Reads raw CDC data from Kafka into Iceberg bronze tables (Polaris catalog `lakehouse`,
visible to Spark, Trino and every other Iceberg client as soon as they are written),
then loads the bronze tables declared with a JDBC source (`jdbc_to_bronze`: full / incremental /
period loads straight from the database, no Kafka) when any is enabled.
When it finishes, it triggers the silver DAG.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from alerting import notify_failure
from bronze_tasks import build_bronze_ingestion_tasks
from spark_submit_defaults import dq_kwargs

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_failure,
}


with DAG(
    dag_id="lakehouse_bronze_ingestion",
    description="Kafka / JDBC → Bronze ingestion for Olist + Clickstream",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "spark", "bronze"],
    doc_md=__doc__,
) as dag:
    ingestion_tasks = build_bronze_ingestion_tasks()

    dq_bronze = SparkSubmitOperator(task_id="dq_bronze", **dq_kwargs("bronze"))

    ingestion_tasks[-1] >> dq_bronze
