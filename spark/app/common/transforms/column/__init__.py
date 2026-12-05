"""Single-column OOP transform registry."""

from __future__ import annotations

from common.transforms.base import ColumnTransform
from common.transforms.column.cdc_timestamp import CdcTimestampTransform
from common.transforms.column.collapse_whitespace import CollapseWhitespaceTransform
from common.transforms.column.digits_only import DigitsOnlyTransform
from common.transforms.column.flexible_date import FlexibleDateTransform
from common.transforms.column.flexible_timestamp import FlexibleTimestampTransform
from common.transforms.column.initcap import InitcapTransform
from common.transforms.column.lower import LowerTransform
from common.transforms.column.null_if_blank import NullIfBlankTransform
from common.transforms.column.sha256 import Sha256Transform
from common.transforms.column.trim import TrimTransform
from common.transforms.column.upper import UpperTransform

_INSTANCES: tuple[ColumnTransform, ...] = (
    TrimTransform(),
    UpperTransform(),
    LowerTransform(),
    InitcapTransform(),
    CollapseWhitespaceTransform(),
    NullIfBlankTransform(),
    DigitsOnlyTransform(),
    Sha256Transform(),
    CdcTimestampTransform(),
    FlexibleTimestampTransform(),
    FlexibleDateTransform(),
)

COLUMN_TRANSFORMS: dict[str, ColumnTransform] = {t.name: t for t in _INSTANCES}

__all__ = [
    "COLUMN_TRANSFORMS",
    "CdcTimestampTransform",
    "CollapseWhitespaceTransform",
    "DigitsOnlyTransform",
    "FlexibleDateTransform",
    "FlexibleTimestampTransform",
    "InitcapTransform",
    "LowerTransform",
    "NullIfBlankTransform",
    "Sha256Transform",
    "TrimTransform",
    "UpperTransform",
]
