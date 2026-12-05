"""Uniqueness check on business / primary key columns."""

from __future__ import annotations

from pyspark.sql import DataFrame

from common.quality.base import CheckResult, QualityCheck


class UniqueKeyCheck(QualityCheck):
    """Fails if duplicate combinations exist across ``columns``."""

    name = "unique"

    def __init__(self, columns: list[str]) -> None:
        self.columns = list(columns)

    def evaluate(self, df: DataFrame, table_name: str, total: int) -> list[CheckResult]:
        if not self.columns:
            return []
        distinct = df.select(*self.columns).distinct().count()
        dupes = total - distinct
        return [
            CheckResult(
                table=table_name,
                check="no_duplicates",
                passed=dupes == 0,
                detail=f"{dupes} duplicates",
            )
        ]
