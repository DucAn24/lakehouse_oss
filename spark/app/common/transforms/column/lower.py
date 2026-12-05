from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import lower

from common.transforms.base import ColumnTransform


class LowerTransform(ColumnTransform):
    name = "lower"

    def apply(self, column: Column) -> Column:
        return lower(column)
