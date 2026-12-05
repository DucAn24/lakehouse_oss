"""Layer quality check definitions (Bronze, Silver, Gold) and validator builder."""

from __future__ import annotations

from pyspark.sql.functions import coalesce, col, expr, lit

from common.metadata import bronze_tables, silver_tables
from common.quality.base import QualityCheck, TableValidator
from common.quality.checks import NotNullCheck, SqlRuleCheck, UniqueKeyCheck
from common.tables import table_id

# Business keys of each bronze table (key columns inside the Debezium `after` struct).
BRONZE_KEYS: dict[str, list[str]] = {name: list(spec.keys) for name, spec in bronze_tables().items()}


def get_bronze_checks() -> dict[str, dict]:
    """Bronze holds raw CDC / JDBC events, so several rows per key are expected (insert + updates).

    Checks cover the envelope (op / ts_ms / after), that every non-delete event carries its
    business key, plus any custom SQL rules declared in metadata/bronze/<table>.yml.
    """
    checks = {}
    for table, spec in bronze_tables().items():
        rules = {
            "Valid CDC op": col("op").isin(["c", "r", "u"]),
            "Has ts_ms": col("ts_ms") > 0,
            "Has after image": col("after").isNotNull(),
            **{rule_name: expr(sql) for rule_name, sql in spec.quality_rules.items()},
        }
        checks[table] = {
            "table": table_id("bronze", table),
            "primary_keys": [f"after.{k}" for k in spec.keys],
            "row_filter": col("op") != "d",
            "check_duplicates": False,
            "rules": rules,
        }
    return checks


def get_silver_checks() -> dict[str, dict]:
    """Silver quality checks generated from metadata/silver/*.yml (primary keys + SQL rules)."""
    return {
        table: {
            "table": table_id("silver", table),
            "primary_keys": list(spec.keys),
            "rules": {rule_name: expr(sql) for rule_name, sql in spec.quality_rules.items()},
        }
        for table, spec in silver_tables().items()
    }


def get_gold_checks() -> dict[str, dict]:
    # Gold builders coalesce missing dimension lookups to -1 (unknown member), so an FK rule
    # is "resolved" = not -1 / not null; up to 5 % unknown is tolerated by the rule threshold.
    def resolved(column: str):
        return coalesce(col(column), lit(-1)) != -1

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
                "Valid review score": col("review_score").between(1, 5),
            },
        },
        # Clickstream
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
                "Non-negative Total": col("total_usd") >= 0,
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
                "Valid rating": col("rating").between(1, 5),
            },
        },
    }


CHECKS = {
    "bronze": get_bronze_checks,
    "silver": get_silver_checks,
    "gold": get_gold_checks,
}


def build_validator(table_name: str, cfg: dict) -> TableValidator:
    """Convert a layer check config dict into an OOP ``TableValidator``."""
    checks: list[QualityCheck] = []
    primary_keys = list(cfg.get("primary_keys") or [])
    if primary_keys:
        checks.append(NotNullCheck(primary_keys))
        if cfg.get("check_duplicates", True):
            checks.append(UniqueKeyCheck(primary_keys))
    for rule_name, condition in (cfg.get("rules") or {}).items():
        checks.append(SqlRuleCheck(rule_name, condition))
    return TableValidator(
        table_name=table_name,
        table=cfg["table"],
        checks=checks,
        row_filter=cfg.get("row_filter"),
    )
