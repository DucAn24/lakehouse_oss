"""Static consistency checks for spark/app (no Spark or Airflow needed).

    python scripts/check_spark_layout.py

Fails (exit 1) when:
  - a `from common.<mod> import <name>` does not resolve, or old flat imports (utils, config, ...) remain
  - a DAG references a job file that does not exist
  - any metadata YAML under spark/app/metadata/ fails schema or cross-reference validation
  - a custom_transform hook in silver metadata does not point at a defined function
  - the gold tables in common/tables.py, dbt models, and gold DQ rules disagree
"""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "spark" / "app"
DAGS = ROOT / "airflow" / "dags"
DBT_MODELS = ROOT / "dbt" / "models"
problems: list[str] = []

sys.path.insert(0, str(APP))


def parse(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


# 1. imports of the shared package resolve ------------------------------------------------
defined: dict[str, set[str]] = {}
for path in (APP / "common").rglob("*.py"):
    rel_parts = path.relative_to(APP / "common").with_suffix("").parts
    mod_key = ".".join(rel_parts[:-1]) if rel_parts[-1] == "__init__" else ".".join(rel_parts)
    names: set[str] = set()
    for node in parse(path).body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            names |= {t.id for t in node.targets if isinstance(t, ast.Name)}
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
        elif isinstance(node, ast.ImportFrom):
            names |= {a.asname or a.name for a in node.names}
    defined[mod_key] = names

py_files = sorted(APP.rglob("*.py"))
for path in py_files:
    for node in ast.walk(parse(path)):
        if not isinstance(node, ast.ImportFrom) or not node.module:
            continue
        if node.module.startswith("common."):
            mod = node.module.split(".", 1)[1]
            for alias in node.names:
                if alias.name not in defined.get(mod, set()):
                    problems.append(f"{rel(path)}: cannot import {alias.name} from {node.module}")
        elif node.module in ("config", "utils", "pipeline_metrics", "data_quality"):
            problems.append(f"{rel(path)}: old flat import `from {node.module}` (use common.*)")

# 2. every job path referenced by the DAGs exists -----------------------------------------
consts = {
    "SPARK_APP_DIR": APP,
    "JOBS_DIR": APP / "jobs",
    "BRONZE_JOBS": APP / "jobs" / "bronze",
    "SILVER_JOBS": APP / "jobs" / "silver",
    "OPS_JOBS": APP / "jobs" / "ops",
}
dag_paths = 0
for dag_file in sorted(DAGS.glob("*.py")):
    for const, rest in re.findall(r'f"\{([A-Z_]+)\}(/[^"{}]+\.py)"', dag_file.read_text(encoding="utf-8")):
        dag_paths += 1
        target = consts[const] / rest.lstrip("/")
        if not target.is_file():
            problems.append(f"{rel(dag_file)}: job not found {rel(target)}")

# 3. bronze & silver metadata YAML validation ---------------------------------------------
from common.metadata import CustomTransform, MetadataError, load_metadata  # noqa: E402

bronze_specs, silver_specs = {}, {}
try:
    bronze_specs, silver_specs = load_metadata(APP / "metadata")
except MetadataError as exc:
    problems.append(str(exc))

for runner in (
    APP / "jobs" / "bronze" / "kafka_to_bronze.py",
    APP / "jobs" / "bronze" / "jdbc_to_bronze.py",
    APP / "jobs" / "silver" / "run_silver.py",
):
    if not runner.is_file():
        problems.append(f"generic runner not found: {rel(runner)}")

for table, spec in silver_specs.items():
    for step in spec.enrich:
        if isinstance(step, CustomTransform):
            mod, func = step.function.rsplit(".", 1)
            mod_path = APP / (mod.replace(".", "/") + ".py")
            if not mod_path.is_file():
                problems.append(f"silver/{table}.yml: custom_transform module not found ({rel(mod_path)})")
            else:
                defined_targets = {n.name for n in parse(mod_path).body if isinstance(n, (ast.FunctionDef, ast.ClassDef))}
                if func not in defined_targets:
                    problems.append(f"silver/{table}.yml: custom_transform {func} not found in {rel(mod_path)}")

# 4. gold registry <-> dbt models <-> gold quality rules ----------------------------------
gold_tables: list[str] = []
for node in parse(APP / "common" / "tables.py").body:
    if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "_GOLD_TABLES":
        gold_tables = [e.value for e in node.value.elts]

if not gold_tables:
    problems.append("common/tables.py: _GOLD_TABLES not found as a literal assignment")

dbt_models = {p.stem for p in DBT_MODELS.rglob("*.sql")}
if dbt_models != set(gold_tables):
    problems.append(
        f"gold: tables without a dbt model={sorted(set(gold_tables) - dbt_models)}, "
        f"dbt models not in common/tables.py={sorted(dbt_models - set(gold_tables))}"
    )

gold_quality: list[str] = []
for node in parse(APP / "common" / "quality" / "suites.py").body:
    if isinstance(node, ast.FunctionDef) and node.name == "get_gold_checks":
        returns = [n for n in ast.walk(node) if isinstance(n, ast.Return) and isinstance(n.value, ast.Dict)]
        keys = returns[-1].value.keys if returns else []
        if not returns or not all(isinstance(k, ast.Constant) for k in keys):
            problems.append("common/quality/suites.py: get_gold_checks must end with `return {...}` using literal string keys")
        else:
            gold_quality = [k.value for k in keys]

if set(gold_quality) != set(gold_tables):
    problems.append(
        f"gold: tables only in quality rules={sorted(set(gold_quality) - set(gold_tables))}, "
        f"only in registry={sorted(set(gold_tables) - set(gold_quality))}"
    )

total_tables = len(bronze_specs) + len(silver_specs) + len(gold_tables)
print(f"Checked {len(py_files)} python files, {dag_paths} DAG job paths, {total_tables} registry tables")
if problems:
    print("\n".join(f"  - {p}" for p in problems))
    sys.exit(1)
print("OK")
