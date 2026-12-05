from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import coalesce, col, desc, row_number, when
from pyspark.sql.window import Window

from common.transforms.base import DataFrameTransform

_OP = "_cdc_op"
_TS = "_cdc_ts_ms"


def _op_priority(op: Column) -> Column:
    return when(op == "d", 2).when(op == "r", 0).otherwise(1)


class CdcDedupTransform(DataFrameTransform):
    """Extract the latest CDC record per business key and drop keys whose latest event is a delete."""

    name = "cdc_dedup"

    def __init__(
        self,
        key_cols: list[str],
        ts_col: str = "ts_ms",
        select_after: bool = True,
        keep_cdc_meta: bool = False,
    ) -> None:
        self.key_cols = list(key_cols)
        self.ts_col = ts_col
        self.select_after = select_after
        self.keep_cdc_meta = keep_cdc_meta

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        drop_meta = [] if self.keep_cdc_meta else [_OP, _TS]

        if self.select_after and "before" in df.columns:
            keys = [
                coalesce(col(f"after.{k}"), col(f"before.{k}")).alias(f"_key_{i}")
                for i, k in enumerate(self.key_cols)
            ]
            key_names = [f"_key_{i}" for i in range(len(self.key_cols))]
            events = df.select(col("op").alias(_OP), col(self.ts_col).alias(_TS), *keys, "after.*")
            window_spec = Window.partitionBy(*key_names).orderBy(desc(_TS), _op_priority(col(_OP)).desc())
            return (
                events.withColumn("_row_num", row_number().over(window_spec))
                .filter((col("_row_num") == 1) & (col(_OP) != "d"))
                .drop("_row_num", *drop_meta, *key_names)
            )

        if self.select_after:
            df_events = df.filter(col("op") != "d").select("after.*", col("op").alias(_OP), col(self.ts_col).alias(_TS))
        else:
            df_events = df.withColumn(_OP, col("op")).withColumn(_TS, col(self.ts_col))

        window_spec = Window.partitionBy(*self.key_cols).orderBy(desc(_TS), _op_priority(col(_OP)).desc())
        return (
            df_events.withColumn("_row_num", row_number().over(window_spec))
            .filter((col("_row_num") == 1) & (col(_OP) != "d"))
            .drop("_row_num", *drop_meta)
        )
