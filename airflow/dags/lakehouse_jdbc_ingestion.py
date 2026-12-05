"""
lakehouse_jdbc_ingestion
========================
Database → Bronze ingestion **without Kafka / Debezium CDC**: reads the bronze tables declared with
``source: {jdbc: ...}`` in ``spark/app/metadata/bronze/*.yml`` straight from the source database
(JDBC) and writes them to the Iceberg bronze layer, in the same layout as the CDC bronze tables, so
the silver jobs consume them unchanged.

Load modes (``load.mode`` in each YAML, or the ``mode`` param of a manual run):

* **full** – re-read the whole table and replace the bronze table.
* **incremental** – append only rows whose ``load.column`` (watermark) is above the max already in bronze.
* **period** – re-load one time window of ``load.column`` (default: the previous ``load.period``;
  set ``start`` / ``end`` to backfill any range, e.g. ``2018-01-01`` → ``2018-02-01``).

Trigger with config ("Trigger DAG w/ config") to load one ``table``, force a ``mode``, or backfill a
window. Then ``dq_bronze_jdbc`` validates the JDBC bronze tables.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import Param

from alerting import notify_failure
from bronze_tasks import jdbc_to_bronze_task, load_enabled_jdbc_tables
from spark_submit_defaults import dq_kwargs

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="lakehouse_jdbc_ingestion",
    description="Database (JDBC) → Bronze: full / incremental / period loads, no Kafka CDC",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "spark", "bronze", "jdbc"],
    doc_md=__doc__,
    params={
        "table": Param(
            "",
            type="string",
            description="JDBC bronze table to load, empty = every enabled JDBC table ("
            + (", ".join(load_enabled_jdbc_tables()) or "none enabled yet")
            + ")",
        ),
        "mode": Param(
            "yaml",
            type="string",
            enum=["yaml", "full", "incremental", "period"],
            description="Load mode: `yaml` = each table's load.mode",
        ),
        "start": Param("", type="string", description="period mode: window start, inclusive (e.g. 2018-01-01)"),
        "end": Param("", type="string", description="period mode: window end, exclusive (e.g. 2018-02-01)"),
    },
) as dag:
    jdbc_to_bronze = jdbc_to_bronze_task(
        application_args=[
            "--batch-id", "{{ run_id }}",
            "--table", "{{ params.table }}",
            "--mode", "{{ params.mode }}",
            "--start", "{{ params.start }}",
            "--end", "{{ params.end }}",
        ],
    )

    dq_bronze_jdbc = SparkSubmitOperator(task_id="dq_bronze_jdbc", **dq_kwargs("bronze", source="jdbc"))

    jdbc_to_bronze >> dq_bronze_jdbc
