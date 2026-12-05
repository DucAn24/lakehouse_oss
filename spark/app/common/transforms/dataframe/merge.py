from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import broadcast, col

from common.transforms.base import DataFrameTransform
from common.transforms.dataframe.cdc_dedup import CdcDedupTransform


class MergeTransform(DataFrameTransform):
    """Join/merge another lakehouse table into the current DataFrame."""

    name = "merge"

    def __init__(
        self,
        source: str,
        join_on: dict[str, str],
        layer: str = "bronze",
        how: str = "left",
        select_cols: list[str] | None = None,
        cdc_keys: list[str] | None = None,
        broadcast_right: bool = False,
        drop_right_keys: bool = True,
    ) -> None:
        self.source = source
        self.join_on = dict(join_on)
        self.layer = layer
        self.how = how
        self.select_cols = list(select_cols) if select_cols is not None else None
        self.cdc_keys = list(cdc_keys) if cdc_keys else None
        self.broadcast_right = broadcast_right
        self.drop_right_keys = drop_right_keys

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        from common.tables import table_id

        right = spark.table(table_id(self.layer, self.source))
        if self.layer == "bronze":
            if self.cdc_keys:
                right = CdcDedupTransform(self.cdc_keys).apply(spark, right)
            elif "after" in right.columns:
                right = right.filter(col("op") != "d").select("after.*")

        if self.select_cols is not None:
            needed = list(dict.fromkeys([*self.select_cols, *self.join_on.values()]))
            right = right.select(*needed)

        right_df = broadcast(right) if self.broadcast_right else right
        join_cond = reduce(lambda a, b: a & b, [df[left_k] == right_df[right_k] for left_k, right_k in self.join_on.items()])
        joined = df.join(right_df, join_cond, self.how)
        if self.drop_right_keys:
            for right_k in self.join_on.values():
                joined = joined.drop(right_df[right_k])
        return joined
