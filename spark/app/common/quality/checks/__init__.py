"""Built-in OOP quality checks registry."""

from __future__ import annotations

from typing import Any

from common.quality.base import QualityCheck
from common.quality.checks.not_null import NotNullCheck
from common.quality.checks.sql_rule import SqlRuleCheck
from common.quality.checks.unique import UniqueKeyCheck

QUALITY_CHECKS: dict[str, type[QualityCheck]] = {
    cls.name: cls
    for cls in (
        NotNullCheck,
        UniqueKeyCheck,
        SqlRuleCheck,
    )
}


def build_quality_check(name: str, **params: Any) -> QualityCheck:
    """Instantiate a built-in ``QualityCheck`` by its registry name."""
    if name not in QUALITY_CHECKS:
        raise KeyError(f"Unknown quality check {name!r} (known: {sorted(QUALITY_CHECKS)})")
    return QUALITY_CHECKS[name](**params)


__all__ = [
    "NotNullCheck",
    "QUALITY_CHECKS",
    "SqlRuleCheck",
    "UniqueKeyCheck",
    "build_quality_check",
]
