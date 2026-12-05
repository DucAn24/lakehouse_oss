from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import regexp_replace

from common.transforms.base import ColumnTransform


class DigitsOnlyTransform(ColumnTransform):
    name = "digits_only"

    def apply(self, column: Column) -> Column:
        return regexp_replace(column.cast("string"), r"[^0-9]", "")
