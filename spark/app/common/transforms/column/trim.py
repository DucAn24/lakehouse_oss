from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import trim

from common.transforms.base import ColumnTransform


class TrimTransform(ColumnTransform):
    name = "trim"

    def apply(self, column: Column) -> Column:
        return trim(column)
