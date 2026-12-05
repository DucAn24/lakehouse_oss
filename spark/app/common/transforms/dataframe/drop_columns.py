from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from common.transforms.base import DataFrameTransform


class DropColumnsTransform(DataFrameTransform):
    """Drop a list of columns from the DataFrame."""

    name = "drop_columns"

    def __init__(self, columns: list[str]) -> None:
        self.columns = list(columns)

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        return df.drop(*self.columns)
