"""Object-oriented column and DataFrame transforms package.

Each transform lives in its own module under:
  - ``common/transforms/column/<name>.py``     (``ColumnTransform`` subclasses)
  - ``common/transforms/dataframe/<name>.py``  (``DataFrameTransform`` subclasses)
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame

from common.transforms.base import ColumnTransform, DataFrameTransform, TransformPipeline
from common.transforms.column import (
    COLUMN_TRANSFORMS,
    CdcTimestampTransform,
    CollapseWhitespaceTransform,
    DigitsOnlyTransform,
    FlexibleDateTransform,
    FlexibleTimestampTransform,
    InitcapTransform,
    LowerTransform,
    NullIfBlankTransform,
    Sha256Transform,
    TrimTransform,
    UpperTransform,
)
from common.transforms.dataframe import (
    DATAFRAME_TRANSFORMS,
    AggregateTransform,
    CdcDedupTransform,
    ClipRangeTransform,
    DedupTransform,
    DropColumnsTransform,
    DropNullsTransform,
    FillNullsTransform,
    FilterTransform,
    MergeTransform,
    RenameColumnsTransform,
    UnionTransform,
    build_df_transform,
)

TRANSFORMS = COLUMN_TRANSFORMS


# Backwards-compatible functional helpers
def safe_to_timestamp(column: Column) -> Column:
    return COLUMN_TRANSFORMS["cdc_timestamp"].apply(column)


def parse_flexible_timestamp(column: Column) -> Column:
    return COLUMN_TRANSFORMS["flexible_timestamp"].apply(column)


def parse_flexible_date(column: Column) -> Column:
    return COLUMN_TRANSFORMS["flexible_date"].apply(column)


def extract_cdc_latest(
    df: DataFrame,
    key_cols: list[str],
    ts_col: str = "ts_ms",
    select_after: bool = True,
    keep_cdc_meta: bool = False,
) -> DataFrame:
    return CdcDedupTransform(
        key_cols=key_cols,
        ts_col=ts_col,
        select_after=select_after,
        keep_cdc_meta=keep_cdc_meta,
    ).apply(df.sparkSession, df)


__all__ = [
    "AggregateTransform",
    "COLUMN_TRANSFORMS",
    "CdcDedupTransform",
    "CdcTimestampTransform",
    "ClipRangeTransform",
    "CollapseWhitespaceTransform",
    "ColumnTransform",
    "DATAFRAME_TRANSFORMS",
    "DataFrameTransform",
    "DedupTransform",
    "DigitsOnlyTransform",
    "DropColumnsTransform",
    "DropNullsTransform",
    "FillNullsTransform",
    "FilterTransform",
    "FlexibleDateTransform",
    "FlexibleTimestampTransform",
    "InitcapTransform",
    "LowerTransform",
    "MergeTransform",
    "NullIfBlankTransform",
    "RenameColumnsTransform",
    "Sha256Transform",
    "TRANSFORMS",
    "TransformPipeline",
    "TrimTransform",
    "UnionTransform",
    "UpperTransform",
    "build_df_transform",
    "extract_cdc_latest",
    "parse_flexible_date",
    "parse_flexible_timestamp",
    "safe_to_timestamp",
]
