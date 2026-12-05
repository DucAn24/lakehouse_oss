from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from common.transforms.base import DataFrameTransform


class RenameColumnsTransform(DataFrameTransform):
    """Rename columns according to ``mapping`` (old_name -> new_name)."""

    name = "rename"

    def __init__(self, mapping: dict[str, str]) -> None:
        self.mapping = dict(mapping)

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        result = df
        for old_name, new_name in self.mapping.items():
            result = result.withColumnRenamed(old_name, new_name)
        return result
