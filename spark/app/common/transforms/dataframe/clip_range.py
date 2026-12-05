from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, when

from common.transforms.base import DataFrameTransform


class ClipRangeTransform(DataFrameTransform):
    """Clamp a numeric column to [min_value, max_value], or nullify out-of-range values."""

    name = "clip_range"

    def __init__(
        self,
        column: str,
        min_value: float | int | None = None,
        max_value: float | int | None = None,
        null_if_out_of_range: bool = False,
    ) -> None:
        self.column = column
        self.min_value = min_value
        self.max_value = max_value
        self.null_if_out_of_range = null_if_out_of_range

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        c = col(self.column)
        if self.null_if_out_of_range:
            cond = lit(True)
            if self.min_value is not None:
                cond = cond & (c >= lit(self.min_value))
            if self.max_value is not None:
                cond = cond & (c <= lit(self.max_value))
            return df.withColumn(self.column, when(c.isNull() | cond, c).otherwise(lit(None)))
        out = c
        if self.min_value is not None:
            out = when(out < lit(self.min_value), lit(self.min_value)).otherwise(out)
        if self.max_value is not None:
            out = when(out > lit(self.max_value), lit(self.max_value)).otherwise(out)
        return df.withColumn(self.column, out)
