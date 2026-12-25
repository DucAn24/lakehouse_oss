"""Dynamic Airflow task generator for metadata-driven Silver tables.

Reads ``spark/app/metadata/silver/*.yml`` and creates one task per enabled silver table invoking
the generic ``jobs/silver/run_silver.py --table <name>`` runner:
  - ``SparkSubmitOperator`` when effective engine is ``spark`` (default)
  - ``BashOperator`` running ``/opt/duckdb-venv/bin/python`` when effective engine is ``duckdb``

Effective engine precedence: YAML ``engine:`` field > ``PROCESSING_ENGINE`` env var > ``spark``.
"""

from __future__ import annotations

import os
from pathlib import Path

import yaml
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator

from spark_submit_defaults import (
    DUCKDB_PYTHON,
    SILVER_JOBS,
    SPARK_APP_DIR,
    common_kwargs,
    duckdb_bash_env,
    processing_engine,
)


def _metadata_dir() -> Path:
    env = os.environ.get("LAKEHOUSE_METADATA_DIR")
    if env:
        return Path(env)
    container_dir = Path(SPARK_APP_DIR) / "metadata"
    if container_dir.is_dir():
        return container_dir
    return Path(__file__).resolve().parents[2] / "spark" / "app" / "metadata"


def _load_silver_entries() -> list[tuple[str, str, str | None]]:
    """Return ``[(domain, table_name, engine_override), ...]`` ordered by domain then name."""
    silver_dir = _metadata_dir() / "silver"
    entries: list[tuple[str, str, str | None]] = []
    for path in sorted(silver_dir.glob("*.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if data.get("enabled", True) is False:
            continue
        raw_engine = data.get("engine")
        engine = str(raw_engine).strip().lower() if raw_engine is not None else None
        entries.append((str(data.get("domain", "")), str(data.get("table", path.stem)), engine))
    # Keep olist first, then clickstream, then any new domains alphabetically.
    entries.sort(key=lambda item: (0 if item[0] == "olist" else 1 if item[0] == "clickstream" else 2, item[0], item[1]))
    return entries


def load_enabled_silver_specs() -> list[tuple[str, str]]:
    """Return ``[(domain, table_name), ...]`` for every enabled silver YAML, ordered by domain then name."""
    return [(domain, table_name) for domain, table_name, _ in _load_silver_entries()]


def build_silver_tasks() -> list[SparkSubmitOperator | BashOperator]:
    """Build and chain one task per enabled silver table (sequential to keep RAM low)."""
    default_engine = processing_engine()
    tasks: list[SparkSubmitOperator | BashOperator] = []
    for _, table_name, yaml_engine in _load_silver_entries():
        eff_engine = yaml_engine or default_engine
        if eff_engine == "duckdb":
            tasks.append(
                BashOperator(
                    task_id=table_name,
                    bash_command=(
                        f"{DUCKDB_PYTHON} {SILVER_JOBS}/run_silver.py "
                        f'--engine duckdb --table {table_name} --batch-id "{{{{ run_id }}}}"'
                    ),
                    env=duckdb_bash_env(),
                    append_env=True,
                )
            )
        else:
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
