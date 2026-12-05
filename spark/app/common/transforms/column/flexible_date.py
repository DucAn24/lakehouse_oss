from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import coalesce, date_add, from_unixtime, lit, regexp_replace, to_date, to_timestamp, trim, when

from common.transforms.base import ColumnTransform


class FlexibleDateTransform(ColumnTransform):
    """Parse date strings (M/d/yyyy, yyyy-MM-dd, timestamp) or epoch ms/s/days."""

    name = "flexible_date"

    def apply(self, column: Column) -> Column:
        text = trim(regexp_replace(column.cast("string"), r'^["\']|["\']$', ""))
        return coalesce(
            to_date(text, "M/d/yyyy"),
            to_date(text, "yyyy-MM-dd"),
            to_date(to_timestamp(text, "yyyy-MM-dd HH:mm:ss")),
            when(
                text.rlike("^[0-9]+$"),
                coalesce(
                    when(text.cast("long") > 10000000000, to_date(from_unixtime(text.cast("long") / 1000))),
                    when(text.cast("long") > 1000000, to_date(from_unixtime(text.cast("long")))),
                    when(text.cast("long") <= 1000000, date_add(to_date(lit("1970-01-01")), text.cast("int"))),
                ),
            ),
        )
