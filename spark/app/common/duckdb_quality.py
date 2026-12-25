"""DuckDB data quality gate runner (zero PySpark dependency).

Rule-for-rule parity with ``common.quality.suites`` (bronze / silver / gold) so DQ gates can run
inside the lightweight DuckDB venv without starting a JVM or Spark cluster.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog

from common.config import get_logger
from common.duckdb_catalog import (
    create_duckdb_connection,
    load_iceberg_catalog,
    read_table_arrow,
    table_exists,
)
from common.duckdb_catalog import (
    append_rows_duckdb,
)
from common.duckdb_engine import spark_sql_to_duckdb
from common.metadata import bronze_tables, silver_tables
from common.tables import QUALITY_LOG_TABLE, table_id

logger = get_logger("data_quality.duckdb")

_QUALITY_LOG_SCHEMA = pa.schema(
    [
        pa.field("layer", pa.string()),
        pa.field("table_name", pa.string()),
        pa.field("check_name", pa.string()),
        pa.field("passed", pa.bool_()),
        pa.field("detail", pa.string()),
        pa.field("checked_at", pa.string()),
    ]
)


@dataclass(frozen=True)
class DuckDBCheckResult:
    table: str
    check: str
    passed: bool
    detail: str


def _col_ref(name: str) -> str:
    return ".".join('"' + p.replace('"', '""') + '"' for p in name.split("."))


def get_bronze_checks_duckdb() -> dict[str, dict[str, Any]]:
    checks: dict[str, dict[str, Any]] = {}
    for table, spec in bronze_tables().items():
        rules = {
            "Valid CDC op": "op IN ('c', 'r', 'u')",
            "Has ts_ms": "ts_ms > 0",
            "Has after image": "after IS NOT NULL",
            **dict(spec.quality_rules),
        }
        checks[table] = {
            "table": table_id("bronze", table),
            "primary_keys": [f"after.{k}" for k in spec.keys],
            "row_filter": "op <> 'd'",
            "check_duplicates": False,
            "rules": rules,
        }
    return checks


def get_silver_checks_duckdb() -> dict[str, dict[str, Any]]:
    return {
        table: {
            "table": table_id("silver", table),
            "primary_keys": list(spec.keys),
            "rules": dict(spec.quality_rules),
        }
        for table, spec in silver_tables().items()
    }


def get_gold_checks_duckdb() -> dict[str, dict[str, Any]]:
    def resolved(column: str) -> str:
        return f"COALESCE({column}, -1) <> -1"

    return {
        "dim_customer": {"table": table_id("gold", "dim_customer"), "primary_keys": ["customer_sk"], "rules": {}},
        "dim_date": {"table": table_id("gold", "dim_date"), "primary_keys": ["date_sk"], "rules": {}},
        "dim_seller": {"table": table_id("gold", "dim_seller"), "primary_keys": ["seller_sk"], "rules": {}},
        "dim_product": {"table": table_id("gold", "dim_product"), "primary_keys": ["product_sk"], "rules": {}},
        "fact_orders": {
            "table": table_id("gold", "fact_orders"),
            "primary_keys": ["order_item_sk"],
            "rules": {
                "Resolved customer FK": resolved("customer_sk"),
                "Resolved product FK": resolved("product_sk"),
                "Resolved seller FK": resolved("seller_sk"),
                "Resolved date FK": resolved("date_sk"),
            },
        },
        "fact_reviews": {
            "table": table_id("gold", "fact_reviews"),
            "primary_keys": ["review_sk"],
            "rules": {
                "Resolved customer FK": resolved("customer_sk"),
                "Resolved date FK": resolved("date_sk"),
                "Valid review score": "review_score BETWEEN 1 AND 5",
            },
        },
        "dim_device": {"table": table_id("gold", "dim_device"), "primary_keys": ["device_sk"], "rules": {}},
        "dim_traffic_source": {"table": table_id("gold", "dim_traffic_source"), "primary_keys": ["source_sk"], "rules": {}},
        "dim_click_customer": {"table": table_id("gold", "dim_click_customer"), "primary_keys": ["customer_sk"], "rules": {}},
        "dim_click_product": {"table": table_id("gold", "dim_click_product"), "primary_keys": ["product_sk"], "rules": {}},
        "fact_click_orders": {
            "table": table_id("gold", "fact_click_orders"),
            "primary_keys": ["order_sk"],
            "rules": {
                "Resolved customer FK": resolved("customer_sk"),
                "Resolved device FK": resolved("device_sk"),
                "Resolved source FK": resolved("source_sk"),
                "Resolved date FK": resolved("date_sk"),
                "Non-negative Total": "total_usd >= 0",
            },
        },
        "fact_sessions": {
            "table": table_id("gold", "fact_sessions"),
            "primary_keys": ["session_sk"],
            "rules": {
                "Resolved customer FK": resolved("customer_sk"),
                "Resolved device FK": resolved("device_sk"),
                "Resolved source FK": resolved("source_sk"),
                "Resolved date FK": resolved("date_sk"),
            },
        },
        "fact_clickstream_events": {
            "table": table_id("gold", "fact_clickstream_events"),
            "primary_keys": ["event_sk"],
            "rules": {
                "Resolved session FK": resolved("session_sk"),
                "Resolved date FK": resolved("date_sk"),
            },
        },
        "fact_click_reviews": {
            "table": table_id("gold", "fact_click_reviews"),
            "primary_keys": ["review_sk"],
            "rules": {
                "Resolved order FK": resolved("order_sk"),
                "Resolved product FK": resolved("product_sk"),
                "Valid rating": "rating BETWEEN 1 AND 5",
            },
        },
    }


DUCKDB_CHECKS = {
    "bronze": get_bronze_checks_duckdb,
    "silver": get_silver_checks_duckdb,
    "gold": get_gold_checks_duckdb,
}


def _validate_table(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    table_name: str,
    cfg: dict[str, Any],
    max_violation_pct: float = 5.0,
) -> tuple[bool, list[DuckDBCheckResult]]:
    table = cfg["table"]
    if not table_exists(catalog, table):
        logger.error("Cannot read %s (%s): table does not exist", table_name, table)
        return False, [DuckDBCheckResult(table_name, "readable", False, f"Table not found: {table}")]

    raw_view = "_dq_raw"
    view = "_dq_view"
    try:
        arrow_tbl = read_table_arrow(catalog, table)
        con.register(raw_view, arrow_tbl)
    except Exception as exc:
        logger.error("Cannot read %s (%s): %s", table_name, table, exc)
        return False, [DuckDBCheckResult(table_name, "readable", False, str(exc))]

    try:
        row_filter = cfg.get("row_filter")
        if row_filter:
            rel = con.sql(f"SELECT * FROM {raw_view} WHERE ({row_filter})")
        else:
            rel = con.sql(f"SELECT * FROM {raw_view}")
        rel.create_view(view, replace=True)
        col_types = {col: str(dtype) for col, dtype in zip(rel.columns, rel.types)}

        (total,) = con.execute(f"SELECT COUNT(*) FROM {view}").fetchall()[0]
        if total == 0:
            logger.warning("Table %s is empty", table_name)
            return False, [DuckDBCheckResult(table_name, "non_empty", False, "0 records")]

        results: list[DuckDBCheckResult] = []
        primary_keys = list(cfg.get("primary_keys") or [])
        for pk in primary_keys:
            (nulls,) = con.execute(f"SELECT COUNT(*) FROM {view} WHERE {_col_ref(pk)} IS NULL").fetchall()[0]
            results.append(
                DuckDBCheckResult(table_name, f"pk_not_null_{pk}", nulls == 0, f"{nulls}/{total} nulls")
            )

        if primary_keys and cfg.get("check_duplicates", True):
            pk_sql = ", ".join(_col_ref(pk) for pk in primary_keys)
            (distinct_cnt,) = con.execute(
                f"SELECT COUNT(*) FROM (SELECT DISTINCT {pk_sql} FROM {view})"
            ).fetchall()[0]
            dupes = total - distinct_cnt
            results.append(
                DuckDBCheckResult(table_name, "no_duplicates", dupes == 0, f"{dupes} duplicates")
            )

        for rule_name, rule_sql in (cfg.get("rules") or {}).items():
            try:
                duck_sql = spark_sql_to_duckdb(rule_sql, col_types)
                (violations,) = con.execute(
                    f"SELECT COUNT(*) FROM {view} WHERE NOT COALESCE(({duck_sql}), FALSE)"
                ).fetchall()[0]
                pct = (violations / total * 100) if total > 0 else 0.0
                ok = pct <= max_violation_pct
                detail = f"{violations}/{total} ({pct:.1f}%)"
            except Exception as exc:
                logger.exception("%s: rule %s could not be evaluated", table_name, rule_name)
                ok = False
                detail = f"ERROR evaluating rule: {type(exc).__name__}"
            results.append(DuckDBCheckResult(table_name, rule_name, ok, detail))

        passed = all(r.passed for r in results)
        logger.info("%-40s %s  (%d records) [duckdb]", table_name, "PASS" if passed else "FAIL", total)
        return passed, results
    finally:
        try:
            con.unregister(raw_view)
        except Exception:
            pass


def _write_quality_log(catalog: Catalog, layer: str, results: list[DuckDBCheckResult]) -> None:
    if not results:
        return
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    log_table = pa.Table.from_pydict(
        {
            "layer": [layer] * len(results),
            "table_name": [r.table for r in results],
            "check_name": [r.check for r in results],
            "passed": [r.passed for r in results],
            "detail": [r.detail for r in results],
            "checked_at": [now] * len(results),
        },
        schema=_QUALITY_LOG_SCHEMA,
    )
    try:
        append_rows_duckdb(catalog, log_table, QUALITY_LOG_TABLE)
    except Exception:
        logger.warning("Failed to write quality log — continuing", exc_info=True)


def run_quality_checks_duckdb(
    layer: str,
    table: str | None = None,
    source: str | None = None,
    *,
    con: duckdb.DuckDBPyConnection | None = None,
    catalog: Catalog | None = None,
) -> bool:
    """Run all DQ checks for ``layer`` using DuckDB, log results to Iceberg, and return True if all pass."""
    all_checks = DUCKDB_CHECKS[layer]()
    if table:
        if table not in all_checks:
            raise KeyError(f"Unknown {layer} table: {table}")
        checks = {table: all_checks[table]}
    else:
        checks = all_checks

    if source:
        if layer != "bronze":
            raise ValueError("--source only applies to the bronze layer")
        names = {n for n, spec in bronze_tables().items() if spec.source_type == source}
        checks = {n: c for n, c in checks.items() if n in names}
        if not checks:
            logger.info("No enabled %s bronze tables -- nothing to check", source)
            return True

    owns_con = con is None
    active_con = con if con is not None else create_duckdb_connection()
    active_catalog = catalog if catalog is not None else load_iceberg_catalog()
    try:
        all_results: list[DuckDBCheckResult] = []
        all_passed = True
        for table_name, cfg in checks.items():
            ok, results = _validate_table(active_con, active_catalog, table_name, cfg)
            if not ok:
                all_passed = False
            all_results.extend(results)
        _write_quality_log(active_catalog, layer, all_results)
        logger.info("Quality check for [%s]: %s (%d checks) [duckdb]", layer, "PASSED" if all_passed else "FAILED", len(all_results))
        return all_passed
    finally:
        if owns_con:
            active_con.close()
