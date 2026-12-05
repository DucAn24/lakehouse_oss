"""Dynamic Airflow task generator for metadata-driven Silver tables.

Reads ``spark/app/metadata/silver/*.yml`` and creates one ``SparkSubmitOperator`` per enabled
silver table, all invoking the generic ``jobs/silver/run_silver.py --table <name>`` runner.
"""

from __future__ import annotations

import os
from pathlib import Path

import yaml
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from spark_submit_defaults import SILVER_JOBS, SPARK_APP_DIR, common_kwargs


def _metadata_dir() -> Path:
    env = os.environ.get("LAKEHOUSE_METADATA_DIR")
    if env:
        return Path(env)
    container_dir = Path(SPARK_APP_DIR) / "metadata"
    if container_dir.is_dir():
        return container_dir
    return Path(__file__).resolve().parents[2] / "spark" / "app" / "metadata"


def load_enabled_silver_specs() -> list[tuple[str, str]]:
    """Return ``[(domain, table_name), ...]`` for every enabled silver YAML, ordered by domain then name."""
    silver_dir = _metadata_dir() / "silver"
    specs: list[tuple[str, str]] = []
    for path in sorted(silver_dir.glob("*.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if data.get("enabled", True) is False:
            continue
        specs.append((str(data.get("domain", "")), str(data.get("table", path.stem))))
    # Keep olist first, then clickstream, then any new domains alphabetically.
    specs.sort(key=lambda item: (0 if item[0] == "olist" else 1 if item[0] == "clickstream" else 2, item[0], item[1]))
    return specs


def build_silver_tasks() -> list[SparkSubmitOperator]:
    """Build and chain one SparkSubmitOperator per enabled silver table (sequential to keep RAM low)."""
    tasks: list[SparkSubmitOperator] = []
    for _, table_name in load_enabled_silver_specs():
        tasks.append(
            SparkSubmitOperator(
                task_id=table_name,
                **common_kwargs(
                    f"B2S_{table_name}",
                    f"{SILVER_JOBS}/run_silver.py",
                    application_args=["--table", table_name, "--batch-id", "{{ run_id }}"],
                ),
            )
        )
    for current_task, next_task in zip(tasks, tasks[1:]):
        current_task >> next_task
    return tasks
