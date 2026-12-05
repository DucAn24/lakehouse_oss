"""Object-oriented data quality framework for Bronze, Silver, and Gold layers.

Each quality check lives in its own module under ``common/quality/checks/<name>.py``
(``QualityCheck`` subclasses), orchestrated by ``TableValidator`` and ``QualityRunner``
(``common/quality/base.py``), with layer suites in ``common/quality/suites.py``.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from common.quality.base import CheckResult, QualityCheck, QualityRunner, TableValidator
from common.quality.checks import (
    QUALITY_CHECKS,
    NotNullCheck,
    SqlRuleCheck,
    UniqueKeyCheck,
    build_quality_check,
)
from common.quality.suites import (
    BRONZE_KEYS,
    CHECKS,
    build_validator,
    get_bronze_checks,
    get_gold_checks,
    get_silver_checks,
)


# Backwards-compatible functional helpers
def validate_table(
    spark: SparkSession,
    table_name: str,
    table: str,
    primary_keys: list[str],
    rules: dict | None = None,
    row_filter=None,
    check_duplicates: bool = True,
) -> tuple[bool, list[dict]]:
    """Validate an Iceberg table and return ``(passed, list_of_result_dicts)``."""
    validator = build_validator(
        table_name,
        {
            "table": table,
            "primary_keys": primary_keys,
            "rules": rules or {},
            "row_filter": row_filter,
            "check_duplicates": check_duplicates,
        },
    )
    passed, results = validator.validate(spark)
    return passed, [r.to_dict() for r in results]


def run_quality_checks(
    spark: SparkSession,
    layer: str,
    checks: dict[str, dict],
) -> bool:
    """Run all checks for a layer via ``QualityRunner`` and log results to Iceberg."""
    validators = [build_validator(name, cfg) for name, cfg in checks.items()]
    return QualityRunner(layer=layer, validators=validators).run(spark)


__all__ = [
    "BRONZE_KEYS",
    "CHECKS",
    "CheckResult",
    "NotNullCheck",
    "QUALITY_CHECKS",
    "QualityCheck",
    "QualityRunner",
    "SqlRuleCheck",
    "TableValidator",
    "UniqueKeyCheck",
    "build_quality_check",
    "build_validator",
    "get_bronze_checks",
    "get_gold_checks",
    "get_silver_checks",
    "run_quality_checks",
    "validate_table",
]
