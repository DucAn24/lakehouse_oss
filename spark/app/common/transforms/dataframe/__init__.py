"""DataFrame-level OOP transform registry and factory."""

from __future__ import annotations

from typing import Any

from common.transforms.base import DataFrameTransform
from common.transforms.dataframe.aggregate import AggregateTransform
from common.transforms.dataframe.cdc_dedup import CdcDedupTransform
from common.transforms.dataframe.clip_range import ClipRangeTransform
from common.transforms.dataframe.dedup import DedupTransform
from common.transforms.dataframe.drop_columns import DropColumnsTransform
from common.transforms.dataframe.drop_nulls import DropNullsTransform
from common.transforms.dataframe.fill_nulls import FillNullsTransform
from common.transforms.dataframe.filter import FilterTransform
from common.transforms.dataframe.merge import MergeTransform
from common.transforms.dataframe.rename import RenameColumnsTransform
from common.transforms.dataframe.union import UnionTransform

DATAFRAME_TRANSFORMS: dict[str, type[DataFrameTransform]] = {
    cls.name: cls
    for cls in (
        CdcDedupTransform,
        DedupTransform,
        MergeTransform,
        FilterTransform,
        DropNullsTransform,
        FillNullsTransform,
        RenameColumnsTransform,
        DropColumnsTransform,
        ClipRangeTransform,
        UnionTransform,
        AggregateTransform,
    )
}


def build_df_transform(name: str, **params: Any) -> DataFrameTransform:
    """Instantiate a registered DataFrameTransform by name."""
    if name not in DATAFRAME_TRANSFORMS:
        raise ValueError(f"Unknown DataFrame transform {name!r} (known: {sorted(DATAFRAME_TRANSFORMS)})")
    return DATAFRAME_TRANSFORMS[name](**params)


__all__ = [
    "AggregateTransform",
    "CdcDedupTransform",
    "ClipRangeTransform",
    "DATAFRAME_TRANSFORMS",
    "DedupTransform",
    "DropColumnsTransform",
    "DropNullsTransform",
    "FillNullsTransform",
    "FilterTransform",
    "MergeTransform",
    "RenameColumnsTransform",
    "UnionTransform",
    "build_df_transform",
]
