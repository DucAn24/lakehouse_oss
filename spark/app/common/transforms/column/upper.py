from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import upper

from common.transforms.base import ColumnTransform


class UpperTransform(ColumnTransform):
    name = "upper"

    def apply(self, column: Column) -> Column:
        return upper(column)
