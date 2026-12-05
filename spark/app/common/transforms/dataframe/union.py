from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from common.transforms.base import DataFrameTransform


class UnionTransform(DataFrameTransform):
    """Union another lakehouse table onto the current DataFrame (by column name)."""

    name = "union"

    def __init__(
        self,
        source: str,
        layer: str = "silver",
        allow_missing_columns: bool = True,
        dedup_keys: list[str] | None = None,
    ) -> None:
        self.source = source
        self.layer = layer
        self.allow_missing_columns = allow_missing_columns
        self.dedup_keys = list(dedup_keys) if dedup_keys else None

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        from common.tables import table_id

        other = spark.table(table_id(self.layer, self.source))
        unioned = df.unionByName(other, allowMissingColumns=self.allow_missing_columns)
        if self.dedup_keys:
            unioned = unioned.dropDuplicates(self.dedup_keys)
        return unioned
