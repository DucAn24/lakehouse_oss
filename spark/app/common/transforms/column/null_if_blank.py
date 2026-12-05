from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import lit, trim, when

from common.transforms.base import ColumnTransform


class NullIfBlankTransform(ColumnTransform):
    name = "null_if_blank"

    def apply(self, column: Column) -> Column:
        text = trim(column.cast("string"))
        return when(text == "", lit(None)).otherwise(column)
