from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import coalesce, from_unixtime, to_timestamp, trim, when
from pyspark.sql.types import TimestampType

from common.transforms.base import ColumnTransform


class FlexibleTimestampTransform(ColumnTransform):
    """Parse epoch milliseconds or common ISO / SQL timestamp strings."""

    name = "flexible_timestamp"

    def apply(self, column: Column) -> Column:
        text = trim(column.cast("string"))
        return coalesce(
            when(
                text.rlike("^[0-9]+$"),
                from_unixtime(text.cast("long") / 1000).cast(TimestampType()),
            ),
            to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
            to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ssX"),
            to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ss"),
            to_timestamp(text, "yyyy-MM-dd HH:mm:ss"),
            to_timestamp(text),
        )
