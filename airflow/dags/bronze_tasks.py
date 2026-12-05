"""Bronze ingestion tasks: Kafka (Debezium CDC) and, when declared, direct database (JDBC) loads.

``build_bronze_ingestion_tasks()`` returns the chained ingestion tasks of a bronze stage:
``kafka_to_bronze`` always, then ``jdbc_to_bronze`` if any enabled ``spark/app/metadata/bronze/*.yml``
has ``source: {jdbc: ...}`` (full | incremental | period load, see common/jdbc.py). They run one
after the other to keep the Spark cluster's RAM low.
"""

from __future__ import annotations

import yaml
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from silver_tasks import _metadata_dir
from spark_submit_defaults import BRONZE_JOBS, common_kwargs


def load_enabled_jdbc_tables() -> list[str]:
    """Names of the enabled bronze tables read over JDBC (no Spark / common import needed)."""
    names: list[str] = []
    for path in sorted((_metadata_dir() / "bronze").glob("*.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        source = data.get("source")
        if data.get("enabled", True) is not False and isinstance(source, dict) and "jdbc" in source:
            names.append(str(data.get("table", path.stem)))
    return names


def jdbc_to_bronze_task(task_id: str = "jdbc_to_bronze", application_args: list[str] | None = None) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        **common_kwargs(
            "LakehouseJdbcToBronze",
            f"{BRONZE_JOBS}/jdbc_to_bronze.py",
            application_args=application_args or ["--batch-id", "{{ run_id }}"],
        ),
    )


def build_bronze_ingestion_tasks() -> list[SparkSubmitOperator]:
    tasks = [
        SparkSubmitOperator(
            task_id="kafka_to_bronze",
            **common_kwargs(
                "LakehouseKafkaToBronze",
                f"{BRONZE_JOBS}/kafka_to_bronze.py",
                application_args=["--batch-id", "{{ run_id }}"],
            ),
        )
    ]
    if load_enabled_jdbc_tables():
        tasks.append(jdbc_to_bronze_task())
    for current_task, next_task in zip(tasks, tasks[1:]):
        current_task >> next_task
    return tasks
