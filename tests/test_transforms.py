"""common.transforms and common.metrics against a local Spark session (Iceberg catalog)."""

from __future__ import annotations

from pyspark.sql.functions import col, date_format

from common.metrics import record_metric
from common.transforms import extract_cdc_latest, safe_to_timestamp


def _cdc(spark, rows):
    """rows: (op, ts_ms, id, value) -> Debezium-like frame with `before` (deletes only) and `after`."""
    return spark.createDataFrame(
        [(op, ts, (i, None) if op == "d" else None, (i, v) if op != "d" else None) for op, ts, i, v in rows],
        "op string, ts_ms long, before struct<id:string,value:string>, after struct<id:string,value:string>",
    )


def test_safe_to_timestamp_handles_epoch_ms_and_text(spark):
    df = spark.createDataFrame(
        [("1704103200000",), ("2024-01-01 10:00:00",), (None,), ("garbage",)], "raw string"
    ).select(date_format(safe_to_timestamp(col("raw")), "yyyy-MM-dd HH:mm:ss").alias("ts"))
    ts = [r.ts for r in df.collect()]
    assert ts[0] == ts[1] == "2024-01-01 10:00:00"
    assert ts[2] is None
    assert ts[3] is None  # spark.sql.ansi.enabled=false: a bad cast is NULL, not an error


def test_extract_cdc_latest_keeps_newest_version(spark):
    df = _cdc(spark, [("c", 1, "a", "old"), ("u", 5, "a", "new"), ("r", 1, "b", "only")])
    out = extract_cdc_latest(df, key_cols=["id"])
    assert {r.id: r.value for r in out.collect()} == {"a": "new", "b": "only"}
    assert "ts_ms" not in out.columns


def test_extract_cdc_latest_removes_deleted_keys(spark):
    df = _cdc(spark, [("r", 1, "a", "v"), ("r", 1, "b", "v"), ("d", 9, "b", None)])
    assert {r.id for r in extract_cdc_latest(df, key_cols=["id"]).collect()} == {"a"}


def test_extract_cdc_latest_reinsert_after_delete_wins(spark):
    df = _cdc(spark, [("r", 1, "a", "v1"), ("d", 2, "a", None), ("c", 3, "a", "v2")])
    assert [(r.id, r.value) for r in extract_cdc_latest(df, key_cols=["id"]).collect()] == [("a", "v2")]


def test_extract_cdc_latest_without_before_column_only_filters_deletes(spark):
    df = _cdc(spark, [("r", 1, "a", "v"), ("d", 9, "b", None)]).drop("before")
    assert {r.id for r in extract_cdc_latest(df, key_cols=["id"]).collect()} == {"a"}


def test_extract_cdc_latest_flat_frame_drops_keys_whose_newest_event_is_delete(spark):
    # select_after=False: windows before filtering, and a ts tie goes to the delete
    df = spark.createDataFrame(
        [("c", 1, "a"), ("d", 2, "a"), ("u", 5, "b"), ("d", 5, "b"), ("c", 1, "c")], "op string, ts_ms long, id string"
    )
    out = extract_cdc_latest(df, key_cols=["id"], select_after=False)
    assert {r.id for r in out.collect()} == {"c"}


def test_extract_cdc_latest_payload_column_named_op_is_preserved(spark):
    df = spark.createDataFrame(
        [("c", 1, {"id": "a", "op": "payload"}, None)],
        "op string, ts_ms long, after struct<id:string,op:string>, before struct<id:string,op:string>",
    )
    (row,) = extract_cdc_latest(df, key_cols=["id"]).collect()
    assert (row.id, row.op) == ("a", "payload")


def test_extract_cdc_latest_one_row_per_key(spark):
    df = _cdc(spark, [("c", 1, "a", "v1"), ("u", 2, "a", "v2"), ("u", 3, "a", "v3")])
    rows = extract_cdc_latest(df, key_cols=["id"]).collect()
    assert [(r.id, r.value) for r in rows] == [("a", "v3")]


def _cdc_with_offset(spark, rows):
    """rows: (op, ts_ms, offset, id, value) -> Debezium-like frame with _kafka_offset."""
    return spark.createDataFrame(
        [(op, ts, offset, (i, None) if op == "d" else None, (i, v) if op != "d" else None) for op, ts, offset, i, v in rows],
        "op string, ts_ms long, _kafka_offset long, before struct<id:string,value:string>, after struct<id:string,value:string>",
    )


def test_extract_cdc_latest_breaks_same_ms_update_tie_by_kafka_offset(spark):
    df = _cdc_with_offset(spark, [("u", 5, 11, "a", "newer"), ("u", 5, 10, "a", "older")])
    out = extract_cdc_latest(df, key_cols=["id"])
    assert "_kafka_offset" not in out.columns
    assert "_cdc_offset" not in out.columns
    assert [(r.id, r.value) for r in out.collect()] == [("a", "newer")]


def test_extract_cdc_latest_same_ms_reinsert_after_delete_preserved_by_offset(spark):
    df = _cdc_with_offset(spark, [("c", 1, 1, "a", "v1"), ("d", 5, 10, "a", None), ("c", 5, 11, "a", "v2")])
    out = extract_cdc_latest(df, key_cols=["id"])
    assert [(r.id, r.value) for r in out.collect()] == [("a", "v2")]


def test_extract_cdc_latest_same_ms_delete_after_update_dropped_by_offset(spark):
    df = _cdc_with_offset(spark, [("c", 1, 1, "a", "v1"), ("u", 5, 10, "a", "v2"), ("d", 5, 11, "a", None)])
    out = extract_cdc_latest(df, key_cols=["id"])
    assert out.collect() == []


def test_record_metric_writes_a_row(spark):
    from common.tables import METRICS_TABLE

    record_metric(spark, "silver", "unit_metric", 3, 0.5)
    rows = spark.table(METRICS_TABLE).filter(col("table_name") == "unit_metric").collect()
    assert [(r.layer, r.row_count, r.status) for r in rows] == [("silver", 3, "success")]


def test_record_metric_never_raises(spark, monkeypatch):
    import common.metrics as metrics

    # a table in a catalog that does not exist cannot be written; the failure must be swallowed
    monkeypatch.setattr(metrics, "METRICS_TABLE", "no_such_catalog.monitoring.pipeline_metrics")
    record_metric(spark, "gold", "t", 1, 0.1)


# ---- OOP column & DataFrame transforms ---------------------------------------------------
def test_transform_registries_match_metadata_constants():
    from common.metadata import DF_TRANSFORM_NAMES, TRANSFORM_NAMES
    from common.transforms import COLUMN_TRANSFORMS, DATAFRAME_TRANSFORMS, ColumnTransform, DataFrameTransform

    assert set(COLUMN_TRANSFORMS) == set(TRANSFORM_NAMES)
    assert set(DATAFRAME_TRANSFORMS) == set(DF_TRANSFORM_NAMES)
    assert all(isinstance(t, ColumnTransform) for t in COLUMN_TRANSFORMS.values())
    assert all(issubclass(cls, DataFrameTransform) for cls in DATAFRAME_TRANSFORMS.values())


def test_oop_column_transforms(spark):
    from common.transforms import COLUMN_TRANSFORMS

    df = spark.createDataFrame(
        [("  hello   world  ", "   ", "ZIP-01001-99", "alice@example.com")],
        "text string, blank string, zip string, email string",
    )
    out = df.select(
        COLUMN_TRANSFORMS["collapse_whitespace"].apply(col("text")).alias("collapsed"),
        COLUMN_TRANSFORMS["initcap"].apply(COLUMN_TRANSFORMS["collapse_whitespace"].apply(col("text"))).alias("titled"),
        COLUMN_TRANSFORMS["null_if_blank"].apply(col("blank")).alias("nulled"),
        COLUMN_TRANSFORMS["digits_only"].apply(col("zip")).alias("digits"),
        COLUMN_TRANSFORMS["sha256"].apply(col("email")).alias("hashed"),
    ).first()
    assert out.collapsed == "hello world"
    assert out.titled == "Hello World"
    assert out.nulled is None
    assert out.digits == "0100199"
    assert len(out.hashed) == 64


def test_oop_dedup_and_pipeline_transforms(spark):
    from common.transforms import (
        ClipRangeTransform,
        DedupTransform,
        DropColumnsTransform,
        DropNullsTransform,
        FillNullsTransform,
        FilterTransform,
        RenameColumnsTransform,
        TransformPipeline,
        build_df_transform,
    )

    df = spark.createDataFrame(
        [
            ("a", 1, 10.0, None, "drop_me"),
            ("a", 2, 150.0, "vip", "drop_me"),
            ("b", 1, -5.0, None, "drop_me"),
            (None, 3, 20.0, "std", "drop_me"),
        ],
        "id string, ver int, score double, tier string, tmp string",
    )
    pipeline = (
        TransformPipeline()
        .add(DropNullsTransform(["id"]))
        .add(DedupTransform(keys=["id"], order_by=["ver"], descending=True))
        .add(FillNullsTransform({"tier": "STANDARD"}))
        .add(ClipRangeTransform("score", min_value=0.0, max_value=100.0))
        .add(RenameColumnsTransform({"tier": "customer_tier"}))
        .add(DropColumnsTransform(["tmp"]))
        .add(FilterTransform("score >= 0"))
    )
    res = {r.id: r for r in pipeline.apply(spark, df).collect()}
    assert set(res) == {"a", "b"}
    assert (res["a"].ver, res["a"].score, res["a"].customer_tier) == (2, 100.0, "vip")
    assert (res["b"].ver, res["b"].score, res["b"].customer_tier) == (1, 0.0, "STANDARD")
    assert "tmp" not in pipeline.apply(spark, df).columns

    # AggregateTransform via factory
    agg = build_df_transform("aggregate", group_by=["customer_tier"], aggs={"cnt": "count(*)", "sum_score": "sum(score)"})
    agg_rows = {r.customer_tier: (r.cnt, r.sum_score) for r in agg.apply(spark, pipeline.apply(spark, df)).collect()}
    assert agg_rows == {"vip": (1, 100.0), "STANDARD": (1, 0.0)}


def test_oop_merge_and_union_transforms(spark, monkeypatch, tmp_table):
    from common.catalog import create_or_replace
    from common.tables import TABLES
    from common.transforms import MergeTransform, UnionTransform

    lookup_tbl = f"{tmp_table}_lkp"
    extra_tbl = f"{tmp_table}_extra"
    create_or_replace(spark.createDataFrame([("p1", "Beauty"), ("p2", "Tech")], "pid string, cat string"), lookup_tbl)
    create_or_replace(spark.createDataFrame([("p2", 20), ("p3", 30)], "product_id string, qty int"), extra_tbl)
    monkeypatch.setitem(TABLES["silver"], "unit_lkp", lookup_tbl)
    monkeypatch.setitem(TABLES["silver"], "unit_extra", extra_tbl)

    base = spark.createDataFrame([("p1", 10), ("p2", 20)], "product_id string, qty int")
    merged = MergeTransform(
        source="unit_lkp",
        layer="silver",
        join_on={"product_id": "pid"},
        select_cols=["cat"],
        broadcast_right=True,
    ).apply(spark, base)
    assert {r.product_id: r.cat for r in merged.collect()} == {"p1": "Beauty", "p2": "Tech"}
    assert "pid" not in merged.columns

    unioned = UnionTransform(source="unit_extra", layer="silver", dedup_keys=["product_id"]).apply(spark, base)
    assert {r.product_id: r.qty for r in unioned.collect()} == {"p1": 10, "p2": 20, "p3": 30}
