from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from common.transforms.base import DataFrameTransform


class DropNullsTransform(DataFrameTransform):
    """Drop rows containing NULLs in the specified columns."""

    name = "drop_nulls"

    def __init__(self, columns: list[str], how: str = "any") -> None:
        self.columns = list(columns)
        self.how = how

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        return df.dropna(how=self.how, subset=self.columns)
