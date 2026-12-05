"""Abstract base classes for OOP data quality checks, table validation, and suite execution."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession

from common.catalog import append_rows
from common.config import get_logger
from common.tables import QUALITY_LOG_TABLE

logger = get_logger("data_quality")


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single quality check on a table."""

    table: str
    check: str
    passed: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "table": self.table,
            "check": self.check,
            "passed": self.passed,
            "detail": self.detail,
        }


class QualityCheck(ABC):
    """Base class for composable table-level data quality checks."""

    name: str

    @abstractmethod
    def evaluate(self, df: DataFrame, table_name: str, total: int) -> list[CheckResult]:
        """Evaluate this check against ``df`` (with pre-computed row count ``total``)."""

    def __call__(self, df: DataFrame, table_name: str, total: int) -> list[CheckResult]:
        return self.evaluate(df, table_name, total)


class TableValidator:
    """Runs an ordered list of ``QualityCheck`` objects against one Iceberg table."""

    def __init__(
        self,
        table_name: str,
        table: str,
        checks: list[QualityCheck] | None = None,
        row_filter: Any = None,
    ) -> None:
        self.table_name = table_name
        self.table = table
        self.checks: list[QualityCheck] = list(checks or [])
        self.row_filter = row_filter

    def add(self, check: QualityCheck) -> TableValidator:
        self.checks.append(check)
        return self

    def validate(self, spark: SparkSession) -> tuple[bool, list[CheckResult]]:
        """Validate the table and return ``(passed, results)``."""
        try:
            df = spark.table(self.table)
        except Exception as exc:
            logger.error("Cannot read %s (%s): %s", self.table_name, self.table, exc)
            return False, [CheckResult(self.table_name, "readable", False, str(exc))]

        if self.row_filter is not None:
            df = df.filter(self.row_filter)
        total = df.count()
        if total == 0:
            logger.warning("Table %s is empty", self.table_name)
            return False, [CheckResult(self.table_name, "non_empty", False, "0 records")]

        results: list[CheckResult] = []
        for check in self.checks:
            results.extend(check.evaluate(df, self.table_name, total))

        passed = all(r.passed for r in results)
        status = "PASS" if passed else "FAIL"
        logger.info("%-40s %s  (%d records)", self.table_name, status, total)
        return passed, results


class QualityRunner:
    """Executes a collection of ``TableValidator``s for a layer and logs results to Iceberg."""

    def __init__(self, layer: str, validators: list[TableValidator] | None = None) -> None:
        self.layer = layer
        self.validators: list[TableValidator] = list(validators or [])

    def add(self, validator: TableValidator) -> QualityRunner:
        self.validators.append(validator)
        return self

    def run(self, spark: SparkSession) -> bool:
        """Run all validators, persist results to ``QUALITY_LOG_TABLE``, and return True if all pass."""
        all_results: list[CheckResult] = []
        all_passed = True

        for validator in self.validators:
            ok, results = validator.validate(spark)
            if not ok:
                all_passed = False
            all_results.extend(results)

        self._write_quality_log(spark, all_results)
        summary = "PASSED" if all_passed else "FAILED"
        logger.info("Quality check for [%s]: %s (%d checks)", self.layer, summary, len(all_results))
        return all_passed

    def _write_quality_log(self, spark: SparkSession, results: list[CheckResult]) -> None:
        if not results:
            return
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        rows = [
            Row(
                layer=self.layer,
                table_name=r.table,
                check_name=r.check,
                passed=r.passed,
                detail=r.detail,
                checked_at=now,
            )
            for r in results
        ]
        try:
            append_rows(spark.createDataFrame(rows), QUALITY_LOG_TABLE)
        except Exception:
            logger.warning("Failed to write quality log — continuing", exc_info=True)
