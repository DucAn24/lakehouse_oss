"""SQL / Column assertion rule check with configurable violation threshold."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import coalesce, expr, lit

from common.config import get_logger
from common.quality.base import CheckResult, QualityCheck

logger = get_logger("data_quality")


class SqlRuleCheck(QualityCheck):
    """Fails if more than ``max_violation_pct`` % of rows violate ``condition`` (NULL counts as violation)."""

    name = "sql_rule"

    def __init__(self, rule_name: str, condition: Column | str, max_violation_pct: float = 5.0) -> None:
        self.rule_name = rule_name
        self.condition = condition
        self.max_violation_pct = max_violation_pct

    def evaluate(self, df: DataFrame, table_name: str, total: int) -> list[CheckResult]:
        cond = expr(self.condition) if isinstance(self.condition, str) else self.condition
        try:
            violations = df.filter(~coalesce(cond, lit(False))).count()
            pct = (violations / total * 100) if total > 0 else 0.0
            ok = pct <= self.max_violation_pct
            detail = f"{violations}/{total} ({pct:.1f}%)"
        except Exception as exc:
            logger.exception("%s: rule %s could not be evaluated", table_name, self.rule_name)
            ok = False
            detail = f"ERROR evaluating rule: {type(exc).__name__}"
        return [CheckResult(table=table_name, check=self.rule_name, passed=ok, detail=detail)]
