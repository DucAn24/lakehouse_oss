from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession

from common.transforms.base import DataFrameTransform


class FillNullsTransform(DataFrameTransform):
    """Replace NULL values using a column -> default value mapping."""

    name = "fill_nulls"

    def __init__(self, values: dict[str, Any]) -> None:
        self.values = dict(values)

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        return df.fillna(self.values)
