from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import initcap

from common.transforms.base import ColumnTransform


class InitcapTransform(ColumnTransform):
    name = "initcap"

    def apply(self, column: Column) -> Column:
        return initcap(column)
