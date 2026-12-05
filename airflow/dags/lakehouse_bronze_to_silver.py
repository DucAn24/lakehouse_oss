"""
lakehouse_bronze_to_silver
==========================
Standalone Silver DAG for the lakehouse.

Generates one SparkSubmitOperator per enabled table in ``spark/app/metadata/silver/*.yml``
invoking the generic ``jobs/silver/run_silver.py`` runner. Tasks run sequentially so a local
Spark setup does not need to execute them in parallel.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from alerting import notify_failure
from silver_tasks import build_silver_tasks
from spark_submit_defaults import dq_kwargs

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_failure,
}


with DAG(
    dag_id="lakehouse_bronze_to_silver",
    description="Metadata-driven Bronze → Silver transforms for Olist + Clickstream",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "spark", "silver"],
    doc_md=__doc__,
) as dag:
    silver_tasks = build_silver_tasks()

    dq_silver = SparkSubmitOperator(task_id="dq_silver", **dq_kwargs("silver"))

    silver_tasks[-1] >> dq_silver
