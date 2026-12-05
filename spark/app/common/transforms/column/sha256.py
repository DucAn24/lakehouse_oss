from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import lit, sha2, when

from common.transforms.base import ColumnTransform


class Sha256Transform(ColumnTransform):
    name = "sha256"

    def apply(self, column: Column) -> Column:
        return when(column.isNotNull(), sha2(column.cast("string"), 256)).otherwise(lit(None))
