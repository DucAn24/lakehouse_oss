"""Not-null primary key check."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from common.quality.base import CheckResult, QualityCheck


class NotNullCheck(QualityCheck):
    """Fails if any of ``columns`` contains NULL values."""

    name = "not_null"

    def __init__(self, columns: list[str]) -> None:
        self.columns = list(columns)

    def evaluate(self, df: DataFrame, table_name: str, total: int) -> list[CheckResult]:
        results: list[CheckResult] = []
        for column in self.columns:
            nulls = df.filter(col(column).isNull()).count()
            results.append(
                CheckResult(
                    table=table_name,
                    check=f"pk_not_null_{column}",
                    passed=nulls == 0,
                    detail=f"{nulls}/{total} nulls",
                )
            )
        return results
