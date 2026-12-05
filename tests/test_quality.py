"""Data quality framework: rule definitions and validate_table / run_quality_checks."""

from __future__ import annotations

import pytest
from pyspark.sql.functions import col

from common.catalog import create_or_replace
from common.quality import CHECKS, get_bronze_checks, run_quality_checks, validate_table
from common.tables import QUALITY_LOG_TABLE, TABLES


def _save(spark, rows, schema, table):
    create_or_replace(spark.createDataFrame(rows, schema), table)


def _by_check(results):
    return {r["check"]: r for r in results}


# ---- rule definitions --------------------------------------------------------------------
@pytest.mark.parametrize("layer", list(TABLES))
def test_rules_cover_exactly_the_registry(spark, layer):
    checks = CHECKS[layer]()
    assert set(checks) == set(TABLES[layer])
    for table, cfg in checks.items():
        assert cfg["table"] == TABLES[layer][table]
        assert set(cfg) <= {"table", "primary_keys", "rules", "row_filter", "check_duplicates"}


@pytest.mark.parametrize("layer", ["silver", "gold"])
def test_every_silver_and_gold_table_declares_primary_keys(spark, layer):
    assert all(cfg["primary_keys"] for cfg in CHECKS[layer]().values())


def test_bronze_checks_allow_cdc_history_and_target_the_after_image(spark):
    for table, cfg in get_bronze_checks().items():
        assert cfg["check_duplicates"] is False, table
        assert all(pk.startswith("after.") for pk in cfg["primary_keys"]), table


# ---- validate_table ----------------------------------------------------------------------
def test_clean_table_passes(spark, tmp_table):
    _save(spark, [(1, 10), (2, 20)], "id int, v int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"], {"positive": col("v") > 0})
    assert ok
    assert all(r["passed"] for r in results)


def test_missing_table_fails(spark, tmp_table):
    ok, results = validate_table(spark, "t", tmp_table, ["id"])
    assert not ok
    assert results[0]["check"] == "readable"


def test_empty_table_fails(spark, tmp_table):
    _save(spark, [], "id int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"])
    assert not ok
    assert results[0]["check"] == "non_empty"


def test_null_primary_key_fails(spark, tmp_table):
    _save(spark, [(1,), (None,)], "id int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"])
    assert not ok
    assert not _by_check(results)["pk_not_null_id"]["passed"]


def test_duplicate_primary_key_fails(spark, tmp_table):
    _save(spark, [(1,), (1,), (2,)], "id int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"])
    assert not ok
    assert _by_check(results)["no_duplicates"]["detail"] == "1 duplicates"


def test_duplicates_tolerated_when_check_disabled(spark, tmp_table):
    _save(spark, [(1,), (1,)], "id int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"], check_duplicates=False)
    assert ok
    assert "no_duplicates" not in _by_check(results)


def test_composite_key_duplicates(spark, tmp_table):
    _save(spark, [(1, 1), (1, 2), (1, 2)], "a int, b int", tmp_table)
    ok, _ = validate_table(spark, "t", tmp_table, ["a", "b"])
    assert not ok


def test_rule_threshold_is_five_percent(spark, tmp_table):
    # 5 of 100 violations = 5.0 % -> still passes; 6 of 100 fails
    _save(spark, [(i, 0 if i < 5 else 1) for i in range(100)], "id int, v int", tmp_table)
    ok, _ = validate_table(spark, "t", tmp_table, ["id"], {"r": col("v") > 0})
    assert ok

    _save(spark, [(i, 0 if i < 6 else 1) for i in range(100)], "id int, v int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"], {"r": col("v") > 0})
    assert not ok
    assert _by_check(results)["r"]["detail"].startswith("6/100")


def test_null_rule_result_counts_as_violation(spark, tmp_table):
    _save(spark, [(1, None), (2, None)], "id int, v int", tmp_table)
    ok, _ = validate_table(spark, "t", tmp_table, ["id"], {"r": col("v") > 0})
    assert not ok


def test_broken_rule_fails_instead_of_raising(spark, tmp_table):
    _save(spark, [(1,)], "id int", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["id"], {"r": col("missing_column") > 0})
    assert not ok
    assert _by_check(results)["r"]["detail"].startswith("ERROR evaluating rule")


def test_row_filter_restricts_validated_rows(spark, tmp_table):
    # the bad row is a CDC delete, which bronze validation excludes
    _save(spark, [("c", 1), ("d", None)], "op string, id int", tmp_table)
    ok, _ = validate_table(spark, "t", tmp_table, ["id"], row_filter=col("op") != "d")
    assert ok


def test_nested_after_key_is_supported(spark, tmp_table):
    _save(spark, [("c", (1,)), ("c", (None,))], "op string, after struct<id:int>", tmp_table)
    ok, results = validate_table(spark, "t", tmp_table, ["after.id"], check_duplicates=False)
    assert not ok
    assert "pk_not_null_after.id" in _by_check(results)


# ---- run_quality_checks ------------------------------------------------------------------
def test_run_quality_checks_aggregates_and_logs(spark, tmp_table):
    good, bad = f"{tmp_table}_good", f"{tmp_table}_bad"
    _save(spark, [(1,), (2,)], "id int", good)
    _save(spark, [(1,), (1,)], "id int", bad)

    assert run_quality_checks(spark, "silver", {"good": {"table": good, "primary_keys": ["id"]}})
    assert not run_quality_checks(
        spark,
        "silver",
        {"good": {"table": good, "primary_keys": ["id"]}, "bad": {"table": bad, "primary_keys": ["id"]}},
    )

    log = spark.table(QUALITY_LOG_TABLE)
    failed = log.filter((col("table_name") == "bad") & ~col("passed")).collect()
    assert [r.check_name for r in failed] == ["no_duplicates"]
    assert {r.layer for r in failed} == {"silver"}


# ---- OOP quality API (no Spark needed for registry/builder) ------------------------------
def test_quality_check_registry_and_builder():
    from common.quality import (
        QUALITY_CHECKS,
        NotNullCheck,
        QualityRunner,
        SqlRuleCheck,
        TableValidator,
        UniqueKeyCheck,
        build_quality_check,
    )

    assert set(QUALITY_CHECKS) == {"not_null", "unique", "sql_rule"}
    c_nn = build_quality_check("not_null", columns=["id"])
    c_uq = build_quality_check("unique", columns=["id"])
    c_rule = build_quality_check("sql_rule", rule_name="pos", condition="v > 0", max_violation_pct=1.0)
    assert isinstance(c_nn, NotNullCheck)
    assert isinstance(c_uq, UniqueKeyCheck)
    assert isinstance(c_rule, SqlRuleCheck) and c_rule.max_violation_pct == 1.0

    validator = TableValidator("t", "lakehouse.silver.t").add(c_nn).add(c_uq).add(c_rule)
    assert len(validator.checks) == 3
    runner = QualityRunner("silver").add(validator)
    assert len(runner.validators) == 1

    with pytest.raises(KeyError, match="Unknown quality check"):
        build_quality_check("nope")
