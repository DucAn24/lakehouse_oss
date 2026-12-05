from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql.functions import regexp_replace, trim

from common.transforms.base import ColumnTransform


class CollapseWhitespaceTransform(ColumnTransform):
    name = "collapse_whitespace"

    def apply(self, column: Column) -> Column:
        return regexp_replace(trim(column.cast("string")), r"\s+", " ")
