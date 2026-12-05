from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import expr

from common.transforms.base import DataFrameTransform


class AggregateTransform(DataFrameTransform):
    """Group by ``group_by`` columns and compute SQL aggregation expressions."""

    name = "aggregate"

    def __init__(self, group_by: list[str], aggs: dict[str, str]) -> None:
        self.group_by = list(group_by)
        self.aggs = dict(aggs)

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        agg_exprs = [expr(sql).alias(alias) for alias, sql in self.aggs.items()]
        return df.groupBy(*self.group_by).agg(*agg_exprs)
