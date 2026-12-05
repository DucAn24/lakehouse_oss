from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

from common.transforms.base import DataFrameTransform


class DedupTransform(DataFrameTransform):
    """Deduplicate rows on ``keys``, keeping the first row per key ordered by ``order_by``."""

    name = "dedup"

    def __init__(
        self,
        keys: list[str],
        order_by: list[str] | None = None,
        descending: bool = True,
    ) -> None:
        self.keys = list(keys)
        self.order_by = list(order_by or [])
        self.descending = descending

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        if not self.order_by:
            return df.dropDuplicates(self.keys)
        order_exprs = [col(c).desc_nulls_last() if self.descending else col(c).asc_nulls_last() for c in self.order_by]
        w = Window.partitionBy(*self.keys).orderBy(*order_exprs)
        return df.withColumn("_dedup_rn", row_number().over(w)).filter(col("_dedup_rn") == 1).drop("_dedup_rn")
