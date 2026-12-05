from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import from_unixtime, when
from pyspark.sql.types import TimestampType

from common.transforms.base import ColumnTransform


class CdcTimestampTransform(ColumnTransform):
    """Convert column to timestamp, handling both TIMESTAMP and LONG (Debezium epoch ms)."""

    name = "cdc_timestamp"

    def apply(self, column: Column) -> Column:
        return when(
            column.cast("string").rlike("^[0-9]+$"),
            from_unixtime(column.cast("long") / 1000).cast(TimestampType()),
        ).otherwise(
            column.cast(TimestampType()),
        )
