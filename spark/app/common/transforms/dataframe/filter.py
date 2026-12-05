from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import expr

from common.transforms.base import DataFrameTransform


class FilterTransform(DataFrameTransform):
    """Filter rows by one or more Spark SQL boolean expressions."""

    name = "filter"

    def __init__(self, conditions: list[str] | str) -> None:
        self.conditions = [conditions] if isinstance(conditions, str) else list(conditions)

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        result = df
        for cond in self.conditions:
            result = result.filter(expr(cond))
        return result
