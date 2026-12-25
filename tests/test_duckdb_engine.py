"""Tests for the DuckDB + PyIceberg silver & DQ engine (no Java or Docker required).

Uses a local SQLite-backed PyIceberg SqlCatalog inside ``tmp_path`` so the entire test suite —
transforms, SQL transpiler, MERGE/upsert, read_changes, full bronze -> silver E2E across all 16
fixtures, DQ gates, and the ``run_silver.py --engine duckdb`` CLI — runs standalone.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow", reason="pyarrow not installed")
duckdb = pytest.importorskip("duckdb", reason="duckdb not installed")
pytest.importorskip("pyiceberg", reason="pyiceberg not installed")
pytest.importorskip("sqlglot", reason="sqlglot not installed")
pytest.importorskip("sqlalchemy", reason="sqlalchemy not installed (needed for SqlCatalog)")

from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402

from bronze_fixtures import BRONZE  # noqa: E402
from common.duckdb_catalog import (  # noqa: E402
    create_duckdb_connection,
    create_or_replace_duckdb,
    iceberg_ident,
    read_table_arrow,
)
from common.duckdb_engine import (  # noqa: E402
    DUCKDB_COLUMN_TRANSFORMS,
    DUCKDB_DF_TRANSFORMS,
    DuckDBContext,
    run_silver_duckdb,
    spark_sql_to_duckdb,
)
from common.duckdb_quality import DUCKDB_CHECKS, run_quality_checks_duckdb  # noqa: E402
from common.duckdb_writers import read_changes_duckdb, snapshot_ids_duckdb, upsert_with_metrics_duckdb  # noqa: E402
from common.metadata import DF_TRANSFORM_NAMES, SILVER_METADATA_COLUMNS, TRANSFORM_NAMES  # noqa: E402
from common.tables import METRICS_TABLE, SILVER_KEYS, TABLES, table_id  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def _make_catalog(base_dir: Path) -> SqlCatalog:
    wh = base_dir / "warehouse"
    wh.mkdir(parents=True, exist_ok=True)
    db_path = (base_dir / "catalog.db").as_posix()
    return SqlCatalog("lakehouse", uri=f"sqlite:///{db_path}", warehouse=wh.as_posix())


@pytest.fixture()
def duck_env(tmp_path):
    con = create_duckdb_connection()
    catalog = _make_catalog(tmp_path)
    try:
        yield con, catalog
    finally:
        con.close()


def _rows(rel) -> list[dict]:
    tbl = rel.arrow()
    if hasattr(tbl, "read_all"):
        tbl = tbl.read_all()
    return tbl.to_pylist()


def _read_dict(catalog, table: str, key: str | tuple[str, ...]) -> dict:
    rows = read_table_arrow(catalog, table).to_pylist()
    if isinstance(key, tuple):
        return {tuple(r[k] for k in key): r for r in rows}
    return {r[key]: r for r in rows}


def _last_metric(catalog, table_name: str, layer: str | None = None) -> dict:
    rows = read_table_arrow(catalog, METRICS_TABLE).to_pylist()
    filtered = [r for r in rows if r["table_name"] == table_name and (layer is None or r["layer"] == layer)]
    filtered.sort(key=lambda r: r["run_id"])
    return filtered[-1]


# ---- Registry & SQL transpiler -----------------------------------------------------------
def test_duckdb_transform_registries_match_metadata_constants():
    assert set(DUCKDB_COLUMN_TRANSFORMS) == set(TRANSFORM_NAMES)
    assert set(DUCKDB_DF_TRANSFORMS) == set(DF_TRANSFORM_NAMES)


def test_spark_sql_to_duckdb_rewrites():
    # Timestamp cast to double -> EPOCH(col)
    ts_sql = spark_sql_to_duckdb(
        "round((cast(review_answer_timestamp AS double) - cast(review_creation_date AS double)) / 3600.0, 2)",
        col_types={"review_answer_timestamp": "TIMESTAMP WITH TIME ZONE", "review_creation_date": "TIMESTAMP"},
    )
    assert "EPOCH(" in ts_sql.upper()
    assert "TRY_CAST(REVIEW_ANSWER_TIMESTAMP AS DOUBLE)" not in ts_sql.upper()

    # RLIKE -> REGEXP_MATCHES
    assert "REGEXP_MATCHES" in spark_sql_to_duckdb("customer_state RLIKE '^[A-Z]{2}$'").upper()

    # datediff -> DATE_DIFF
    dd = spark_sql_to_duckdb("datediff(order_delivered_customer_date, order_purchase_timestamp)")
    assert "DATE_DIFF" in dd.upper()

    # 3-arg regexp_replace gets 'g' global modifier
    con = create_duckdb_connection()
    rr = spark_sql_to_duckdb("regexp_replace('a-b-c', '-', '_')")
    assert con.execute(f"SELECT {rr}").fetchall()[0][0] == "a_b_c"
    con.close()


# ---- Column & DataFrame transforms -------------------------------------------------------
def test_duckdb_all_column_transforms(duck_env):
    con, _ = duck_env
    con.sql("""
        SELECT
            '  hello   world  ' AS text,
            '   ' AS blank,
            'ZIP-01001-99' AS zip,
            'alice@example.com' AS email,
            '1704103200000' AS ts_ms,
            '2024-01-01 10:00:00' AS ts_str,
            '2024-01-01T10:00:00.123Z' AS ts_iso,
            '1/15/2020' AS d_us,
            '2021-03-02' AS d_iso,
            '18000' AS d_days
    """).create_view("samples", replace=True)

    tx = DUCKDB_COLUMN_TRANSFORMS
    row = _rows(
        con.sql(f"""
            SELECT
                {tx['trim']('text')} AS t_trim,
                {tx['upper'](tx['trim']('text'))} AS t_upper,
                {tx['lower'](tx['trim']('text'))} AS t_lower,
                {tx['initcap'](tx['collapse_whitespace']('text'))} AS t_initcap,
                {tx['collapse_whitespace']('text')} AS t_collapsed,
                {tx['null_if_blank']('blank')} AS t_blank,
                {tx['digits_only']('zip')} AS t_digits,
                {tx['sha256']('email')} AS t_sha,
                strftime({tx['cdc_timestamp']('ts_ms')}, '%Y-%m-%d %H:%M:%S') AS t_cdc_ms,
                strftime({tx['cdc_timestamp']('ts_str')}, '%Y-%m-%d %H:%M:%S') AS t_cdc_str,
                strftime({tx['flexible_timestamp']('ts_iso')}, '%Y-%m-%d %H:%M:%S') AS t_flex_ts,
                CAST({tx['flexible_date']('d_us')} AS VARCHAR) AS t_d_us,
                CAST({tx['flexible_date']('d_iso')} AS VARCHAR) AS t_d_iso,
                CAST({tx['flexible_date']('d_days')} AS VARCHAR) AS t_d_days
            FROM samples
        """)
    )[0]
    assert row["t_trim"] == "hello   world"
    assert row["t_upper"] == "HELLO   WORLD"
    assert row["t_lower"] == "hello   world"
    assert row["t_collapsed"] == "hello world"
    assert row["t_initcap"] == "Hello World"
    assert row["t_blank"] is None
    assert row["t_digits"] == "0100199"
    assert len(row["t_sha"]) == 64
    assert row["t_cdc_ms"] == "2024-01-01 10:00:00"
    assert row["t_cdc_str"] == "2024-01-01 10:00:00"
    assert row["t_flex_ts"] == "2024-01-01 10:00:00"
    assert row["t_d_us"] == "2020-01-15"
    assert row["t_d_iso"] == "2021-03-02"
    assert row["t_d_days"] == "2019-04-14"


def _make_cdc_arrow(rows, with_offset: bool = False, include_before: bool = True, op_field: bool = False):
    payload_type = (
        pa.struct([("id", pa.string()), ("op", pa.string())])
        if op_field
        else pa.struct([("id", pa.string()), ("value", pa.string())])
    )
    fields = [("op", pa.string()), ("ts_ms", pa.int64())]
    data = {"op": [r[0] for r in rows], "ts_ms": [r[1] for r in rows]}
    if with_offset:
        fields.append(("_kafka_offset", pa.int64()))
        data["_kafka_offset"] = [r[2] for r in rows]
        payload_idx = 3
    else:
        payload_idx = 2
    if include_before:
        fields.append(("before", payload_type))
        data["before"] = [r[payload_idx] for r in rows]
        after_idx = payload_idx + 1
    else:
        after_idx = payload_idx
    fields.append(("after", payload_type))
    data["after"] = [r[after_idx] for r in rows]
    return pa.Table.from_pydict(data, schema=pa.schema(fields))


def test_duckdb_cdc_dedup_edge_cases(duck_env):
    con, catalog = duck_env
    ctx = DuckDBContext(con, catalog)
    dedup = DUCKDB_DF_TRANSFORMS["cdc_dedup"]

    # Delete removes key; reinsert after delete wins
    con.register(
        "cdc1",
        _make_cdc_arrow(
            [
                ("r", 1, None, {"id": "a", "value": "v1"}),
                ("d", 2, {"id": "a", "value": None}, None),
                ("c", 3, None, {"id": "a", "value": "v2"}),
                ("r", 1, None, {"id": "b", "value": "vb"}),
                ("d", 9, {"id": "b", "value": None}, None),
            ]
        ),
    )
    res1 = _rows(dedup(ctx, con.sql("SELECT * FROM cdc1"), key_cols=["id"]))
    assert [(r["id"], r["value"]) for r in res1] == [("a", "v2")]

    # Same-ms tie broken by _kafka_offset (reinsert after delete + delete after update)
    con.register(
        "cdc2",
        _make_cdc_arrow(
            [
                ("c", 1, 1, None, {"id": "a", "value": "v1"}),
                ("d", 5, 10, {"id": "a", "value": None}, None),
                ("c", 5, 11, None, {"id": "a", "value": "v2"}),
                ("c", 1, 1, None, {"id": "b", "value": "v1"}),
                ("u", 5, 10, None, {"id": "b", "value": "v2"}),
                ("d", 5, 11, {"id": "b", "value": None}, None),
            ],
            with_offset=True,
        ),
    )
    res2 = _rows(dedup(ctx, con.sql("SELECT * FROM cdc2"), key_cols=["id"]))
    assert [(r["id"], r["value"]) for r in res2] == [("a", "v2")]

    # Payload column named `op` is preserved cleanly
    con.register(
        "cdc3",
        _make_cdc_arrow([("c", 1, None, {"id": "x", "op": "payload"})], op_field=True),
    )
    res3 = _rows(dedup(ctx, con.sql("SELECT * FROM cdc3"), key_cols=["id"]))
    assert [(r["id"], r["op"]) for r in res3] == [("x", "payload")]

    # Without `before` column, only deletes are filtered out
    con.register(
        "cdc4",
        _make_cdc_arrow(
            [("r", 1, {"id": "a", "value": "v"}), ("d", 9, {"id": "b", "value": None})],
            include_before=False,
        ),
    )
    res4 = _rows(dedup(ctx, con.sql("SELECT * FROM cdc4"), key_cols=["id"]))
    assert [r["id"] for r in res4] == ["a"]


def test_duckdb_dataframe_transforms(duck_env, monkeypatch):
    con, catalog = duck_env
    ctx = DuckDBContext(con, catalog)
    df_tx = DUCKDB_DF_TRANSFORMS

    con.register(
        "base",
        pa.Table.from_pydict(
            {
                "id": ["a", "a", "b", None],
                "ver": [1, 2, 1, 3],
                "score": [10.0, 150.0, -5.0, 20.0],
                "tier": [None, "vip", None, "std"],
                "tmp": ["x", "x", "x", "x"],
            }
        ),
    )
    rel = con.sql("SELECT * FROM base")
    rel = df_tx["drop_nulls"](ctx, rel, columns=["id"])
    rel = df_tx["dedup"](ctx, rel, keys=["id"], order_by=["ver"], descending=True)
    rel = df_tx["fill_nulls"](ctx, rel, values={"tier": "STANDARD"})
    rel = df_tx["clip_range"](ctx, rel, column="score", min_value=0.0, max_value=100.0)
    rel = df_tx["rename"](ctx, rel, mapping={"tier": "customer_tier"})
    rel = df_tx["drop_columns"](ctx, rel, columns=["tmp"])
    rel = df_tx["filter"](ctx, rel, conditions="score >= 0")

    rows = {r["id"]: r for r in _rows(rel)}
    assert set(rows) == {"a", "b"}
    assert (rows["a"]["ver"], rows["a"]["score"], rows["a"]["customer_tier"]) == (2, 100.0, "vip")
    assert (rows["b"]["ver"], rows["b"]["score"], rows["b"]["customer_tier"]) == (1, 0.0, "STANDARD")
    assert "tmp" not in rel.columns

    agg = df_tx["aggregate"](ctx, rel, group_by=["customer_tier"], aggs={"cnt": "count(*)", "sum_score": "sum(score)"})
    agg_map = {r["customer_tier"]: (r["cnt"], r["sum_score"]) for r in _rows(agg)}
    assert agg_map == {"vip": (1, 100.0), "STANDARD": (1, 0.0)}

    # Merge + Union against Iceberg tables
    create_or_replace_duckdb(
        catalog,
        pa.Table.from_pydict({"pid": ["a", "b"], "cat": ["Beauty", "Tech"]}),
        "lakehouse.silver.unit_lkp_duck",
    )
    create_or_replace_duckdb(
        catalog,
        pa.Table.from_pydict({"id": ["b", "c"], "score": [0.0, 50.0]}),
        "lakehouse.silver.unit_extra_duck",
    )
    monkeypatch.setitem(TABLES["silver"], "unit_lkp_duck", "lakehouse.silver.unit_lkp_duck")
    monkeypatch.setitem(TABLES["silver"], "unit_extra_duck", "lakehouse.silver.unit_extra_duck")

    merged = df_tx["merge"](
        ctx, rel, source="unit_lkp_duck", layer="silver", join_on={"id": "pid"}, select_cols=["cat"]
    )
    assert {r["id"]: r["cat"] for r in _rows(merged)} == {"a": "Beauty", "b": "Tech"}
    assert "pid" not in merged.columns

    unioned = df_tx["union"](ctx, rel, source="unit_extra_duck", layer="silver", dedup_keys=["id"])
    assert {r["id"] for r in _rows(unioned)} == {"a", "b", "c"}


# ---- Upsert & changelog (mirrors tests/test_upsert.py) -----------------------------------
def _upsert_rel(con, rows, extra: str | None = None):
    if not rows:
        return con.sql("SELECT CAST(NULL AS INT) AS id, CAST(NULL AS VARCHAR) AS name, CAST(NULL AS INT) AS qty, CURRENT_TIMESTAMP AS processed_at WHERE FALSE")
    vals = ", ".join(f"({i}, '{n}', {q})" for i, n, q in rows)
    extra_sel = f", '{extra}' AS extra" if extra is not None else ""
    return con.sql(f"SELECT id, name, qty, CURRENT_TIMESTAMP AS processed_at{extra_sel} FROM (VALUES {vals}) AS v(id, name, qty)")


def test_upsert_first_run_creates_iceberg_v2(duck_env):
    con, catalog = duck_env
    table = "lakehouse.silver.duck_first_run"
    assert upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "b", 2)]), "silver", "duck_first_run", table, ["id"]) == 2
    tbl = catalog.load_table(iceberg_ident(table))
    assert tbl.metadata.format_version == 2
    assert tbl.properties["read.parquet.vectorization.enabled"] == "false"
    assert len(snapshot_ids_duckdb(catalog, table)) == 1
    m = _last_metric(catalog, "duck_first_run")
    assert (m["write_mode"], m["rows_inserted"], m["rows_updated"], m["rows_deleted"]) == ("overwrite", 2, 0, 0)


def test_upsert_rerun_same_data_is_noop(duck_env):
    con, catalog = duck_env
    table = "lakehouse.silver.duck_same"
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "b", 2)]), "silver", "duck_same", table, ["id"])
    before = _read_dict(catalog, table, "id")
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "b", 2)]), "silver", "duck_same", table, ["id"])
    after = _read_dict(catalog, table, "id")
    assert {k: v["processed_at"] for k, v in before.items()} == {k: v["processed_at"] for k, v in after.items()}
    assert len(snapshot_ids_duckdb(catalog, table)) == 1
    m = _last_metric(catalog, "duck_same")
    assert (m["write_mode"], m["rows_inserted"], m["rows_updated"], m["rows_deleted"]) == ("merge", 0, 0, 0)


def test_upsert_merge_insert_update_delete_and_read_changes(duck_env):
    con, catalog = duck_env
    table = "lakehouse.silver.duck_mixed"
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "b", 2), (3, "c", 3)]), "silver", "duck_mixed", table, ["id"])
    before = _read_dict(catalog, table, "id")
    start = snapshot_ids_duckdb(catalog, table)[-1]

    count = upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "B", 2), (4, "d", 4)]), "silver", "duck_mixed", table, ["id"])
    after = _read_dict(catalog, table, "id")
    assert count == 3
    assert set(after) == {1, 2, 4}
    assert after[2]["name"] == "B"
    assert after[1]["processed_at"] == before[1]["processed_at"]
    assert after[2]["processed_at"] >= before[2]["processed_at"]
    m = _last_metric(catalog, "duck_mixed")
    assert (m["write_mode"], m["rows_inserted"], m["rows_updated"], m["rows_deleted"]) == ("merge", 1, 1, 1)

    changes = _rows(read_changes_duckdb(con, catalog, table, ["id"], start))
    non_before = {(r["id"], r["_change_type"]) for r in changes if r["_change_type"] != "UPDATE_BEFORE"}
    assert non_before == {(2, "UPDATE_AFTER"), (3, "DELETE"), (4, "INSERT")}


def test_upsert_time_travel(duck_env):
    con, catalog = duck_env
    table = "lakehouse.silver.duck_tt"
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1)]), "silver", "duck_tt", table, ["id"])
    first = snapshot_ids_duckdb(catalog, table)[-1]
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "b", 2)]), "silver", "duck_tt", table, ["id"])
    assert read_table_arrow(catalog, table, snapshot_id=first).num_rows == 1
    assert read_table_arrow(catalog, table).num_rows == 2


def test_upsert_schema_change_falls_back_to_overwrite(duck_env):
    con, catalog = duck_env
    table = "lakehouse.silver.duck_schema"
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1)]), "silver", "duck_schema", table, ["id"])
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (2, "b", 2)], extra="x"), "silver", "duck_schema", table, ["id"])
    arr = read_table_arrow(catalog, table)
    assert "extra" in arr.column_names
    assert arr.num_rows == 2
    assert _last_metric(catalog, "duck_schema")["write_mode"] == "overwrite"


def test_upsert_duplicate_keys_fail_and_preserve_target(duck_env):
    con, catalog = duck_env
    table = "lakehouse.silver.duck_dupes"
    upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1)]), "silver", "duck_dupes", table, ["id"])
    with pytest.raises(ValueError, match="Duplicate source keys"):
        upsert_with_metrics_duckdb(con, catalog, _upsert_rel(con, [(1, "a", 1), (1, "z", 9)]), "silver", "duck_dupes", table, ["id"])
    assert _last_metric(catalog, "duck_dupes")["status"] == "failed"
    rows = read_table_arrow(catalog, table).to_pylist()
    assert [(r["id"], r["name"]) for r in rows] == [(1, "a")]


# ---- Full Bronze -> Silver E2E on all 16 bronze_fixtures ---------------------------------
def _seed_bronze_duckdb(catalog) -> None:
    assert set(BRONZE) == set(TABLES["bronze"]), "fixtures must cover every bronze table"
    for table, (columns, events) in BRONZE.items():
        after_type = pa.struct([(c, pa.string()) for c in columns])
        schema = pa.schema([("op", pa.string()), ("ts_ms", pa.int64()), ("after", after_type)])
        after_dicts = [dict(zip(columns, values)) for _, _, values in events]
        tbl = pa.Table.from_pydict(
            {
                "op": [op for op, _, _ in events],
                "ts_ms": [ts for _, ts, _ in events],
                "after": after_dicts,
            },
            schema=schema,
        )
        create_or_replace_duckdb(catalog, tbl, table_id("bronze", table))


@pytest.fixture(scope="module")
def e2e_lake(tmp_path_factory):
    base = tmp_path_factory.mktemp("duckdb_e2e")
    con = create_duckdb_connection()
    catalog = _make_catalog(base)
    _seed_bronze_duckdb(catalog)
    assert run_quality_checks_duckdb("bronze", con=con, catalog=catalog), "duckdb bronze quality gate failed"
    for table in TABLES["silver"]:
        run_silver_duckdb(table, batch_id="duck-e2e-run", con=con, catalog=catalog)
    assert run_quality_checks_duckdb("silver", con=con, catalog=catalog), "duckdb silver quality gate failed"
    yield con, catalog, base
    con.close()


def test_e2e_every_silver_table_written_and_metadata_valid(e2e_lake):
    _, catalog, _ = e2e_lake
    checks = DUCKDB_CHECKS["silver"]()
    assert set(SILVER_KEYS) == set(TABLES["silver"])
    for table, ident in TABLES["silver"].items():
        arr = read_table_arrow(catalog, ident)
        assert arr.num_rows > 0, f"silver.{table} is empty"
        for col_name in SILVER_METADATA_COLUMNS:
            assert col_name in arr.column_names, f"silver.{table} missing {col_name}"
        sample = arr.to_pylist()[0]
        assert sample["_source_table"] == table
        assert sample["_cdc_op"] in ("c", "r", "u")
        assert sample["_cdc_ts_ms"] > 0
        assert sample["_record_hash"] is not None
        assert sample["_batch_id"] == "duck-e2e-run"
        assert SILVER_KEYS[table] == checks[table]["primary_keys"]
        assert catalog.load_table(iceberg_ident(ident)).metadata.format_version == 2


def test_e2e_metrics_recorded_for_every_silver_table(e2e_lake):
    _, catalog, _ = e2e_lake
    rows = read_table_arrow(catalog, METRICS_TABLE).to_pylist()
    succeeded = {(r["layer"], r["table_name"]) for r in rows if r["status"] == "success"}
    assert {("silver", t) for t in TABLES["silver"]} <= succeeded


def test_e2e_rerun_is_incremental_noop(e2e_lake):
    con, catalog, _ = e2e_lake
    before = _read_dict(catalog, table_id("silver", "olist_orders"), "order_id")
    run_silver_duckdb("olist_orders", batch_id="duck-e2e-run-2", con=con, catalog=catalog)
    after = _read_dict(catalog, table_id("silver", "olist_orders"), "order_id")
    assert {k: v["processed_at"] for k, v in before.items()} == {k: v["processed_at"] for k, v in after.items()}
    m = _last_metric(catalog, "olist_orders", layer="silver")
    assert (m["write_mode"], m["rows_inserted"], m["rows_updated"], m["rows_deleted"]) == ("merge", 0, 0, 0)


def test_e2e_olist_silver_business_rules(e2e_lake):
    _, catalog, _ = e2e_lake

    customers = _read_dict(catalog, table_id("silver", "olist_customers"), "customer_id")
    assert set(customers) == {"c1", "c2"}
    assert customers["c1"]["customer_city"] == "SAO PAULO"
    assert customers["c1"]["customer_state"] == "SP"
    assert customers["c1"]["customer_region"] == "SUDESTE"
    assert customers["c1"]["customer_latitude"] == pytest.approx(-23.56, abs=1e-3)
    assert customers["c2"]["customer_region"] == "SUDESTE"
    assert customers["c2"]["customer_latitude"] is None

    (seller,) = read_table_arrow(catalog, table_id("silver", "olist_sellers")).to_pylist()
    assert (seller["seller_state"], seller["seller_region"]) == ("PR", "SUL")

    products = _read_dict(catalog, table_id("silver", "olist_products"), "product_id")
    assert products["p1"]["product_category_name_english"] == "health_beauty"
    assert products["p2"]["product_category_name_english"] == "sem_traducao"
    assert products["p1"]["product_volume_cm3"] == 10 * 5 * 4

    orders = _read_dict(catalog, table_id("silver", "olist_orders"), "order_id")
    o1, o2 = orders["o1"], orders["o2"]
    assert o1["order_status"] == "DELIVERED"
    assert o1["is_delivered"] is True
    assert (o1["order_year"], o1["order_month"], o1["order_day"], o1["order_hour"]) == (2018, 1, 1, 10)
    assert o1["actual_delivery_days"] == 9
    assert o1["delivery_delay_days"] == 2
    assert o1["is_delivered_late"] is True
    assert o2["is_delivered"] is False
    assert o2["actual_delivery_days"] is None
    assert o2["is_delivered_late"] is None

    items = _read_dict(catalog, table_id("silver", "olist_order_items"), ("order_id", "order_item_id"))
    assert len(items) == 3
    assert items[("o1", 1)]["total_item_value"] == pytest.approx(110.0)
    assert items[("o1", 1)]["freight_ratio"] == pytest.approx(0.1)

    payments = _read_dict(catalog, table_id("silver", "olist_order_payments"), "order_id")
    assert payments["o1"]["payment_type"] == "CREDIT_CARD"
    assert payments["o1"]["installment_value"] == pytest.approx(53.33)
    assert payments["o1"]["is_installment_payment"] is True
    assert payments["o2"]["is_installment_payment"] is False

    reviews = _read_dict(catalog, table_id("silver", "olist_order_reviews"), "review_id")
    assert (reviews["r1"]["review_rating"], reviews["r1"]["has_comment"]) == ("POSITIVE", True)
    assert (reviews["r2"]["review_rating"], reviews["r2"]["has_comment"]) == ("NEGATIVE", False)
    assert reviews["r1"]["review_response_time_hours"] == pytest.approx(36.0)


def test_e2e_clickstream_silver_business_rules(e2e_lake):
    _, catalog, _ = e2e_lake

    customers = _read_dict(catalog, table_id("silver", "click_customers"), "customer_id")
    assert customers[1]["customer_name"] == "Ann"
    assert customers[1]["country"] == "US"
    assert str(customers[1]["signup_date"]) == "2020-01-15"
    assert str(customers[2]["signup_date"]) == "2021-03-02"
    assert customers[1]["marketing_opt_in"] is True
    assert customers[2]["marketing_opt_in"] is False

    items = read_table_arrow(catalog, table_id("silver", "click_order_items")).to_pylist()
    assert [(r["order_id"], r["product_id"]) for r in items] == [(1, 1)]

    events = _read_dict(catalog, table_id("silver", "click_events"), "event_id")
    assert (events[1]["quantity"], events[1]["payment_method"]) == (0, "NOT_APPLICABLE")
    assert (events[2]["quantity"], events[2]["payment_method"], events[2]["event_type"]) == (1, "CARD", "PURCHASE")

    (review,) = read_table_arrow(catalog, table_id("silver", "click_reviews")).to_pylist()
    assert (review["sentiment"], review["review_text"]) == ("POSITIVE", "nice")


def test_run_silver_cli_duckdb(e2e_lake):
    _, _, base = e2e_lake
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT / "spark" / "app"),
        "ICEBERG_CATALOG_TYPE": "sqlite",
        "ICEBERG_SQL_URI": f"sqlite:///{(base / 'catalog.db').as_posix()}",
        "ICEBERG_WAREHOUSE": (base / "warehouse").as_posix(),
    }
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "spark" / "app" / "jobs" / "silver" / "run_silver.py"),
            "--engine",
            "duckdb",
            "--table",
            "olist_customers",
            "--batch-id",
            "cli-test-batch",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, f"CLI failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"

    dq_proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "spark" / "app" / "jobs" / "ops" / "data_quality.py"),
            "--engine",
            "duckdb",
            "--layer",
            "silver",
            "--table",
            "olist_customers",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert dq_proc.returncode == 0, f"DQ CLI failed:\nSTDOUT:\n{dq_proc.stdout}\nSTDERR:\n{dq_proc.stderr}"


# ---- Gold layer (dbt-duckdb + PyIceberg, no Docker/Trino/Java) ---------------------------
@pytest.fixture(scope="module")
def e2e_gold(e2e_lake, tmp_path_factory):
    pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb not installed")
    from dbt.cli.main import dbtRunner

    con, catalog, base = e2e_lake
    work_dir = tmp_path_factory.mktemp("dbt_duckdb")
    ext_root = work_dir / "external"
    ext_root.mkdir(parents=True, exist_ok=True)

    env_updates = {
        "PROCESSING_ENGINE": "duckdb",
        "ICEBERG_CATALOG_TYPE": "sqlite",
        "ICEBERG_SQL_URI": f"sqlite:///{(base / 'catalog.db').as_posix()}",
        "ICEBERG_WAREHOUSE": (base / "warehouse").as_posix(),
        "DBT_EXTERNAL_ROOT": ext_root.as_posix(),
        "DBT_THREADS": "1",
    }
    saved = {k: os.environ.get(k) for k in env_updates}
    os.environ.update(env_updates)
    try:
        res = dbtRunner().invoke(
            [
                "build",
                "--target",
                "duckdb",
                "--project-dir",
                str(ROOT / "dbt"),
                "--profiles-dir",
                str(ROOT / "dbt"),
                "--target-path",
                str(work_dir / "target"),
                "--log-path",
                str(work_dir / "logs"),
            ]
        )
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    if not res.success:
        failed = [
            f"  {r.node.unique_id}: {r.status} -- {r.message}"
            for r in (res.result or [])
            if getattr(r, "status", None) not in ("success", "pass")
        ]
        raise AssertionError(f"dbt build failed: {res.exception or ''}\n" + "\n".join(failed))

    assert run_quality_checks_duckdb("gold", con=con, catalog=catalog), "duckdb gold quality gate failed"
    return con, catalog, base


def test_e2e_every_gold_table_is_written_and_iceberg_v2(e2e_gold):
    _, catalog, _ = e2e_gold
    for table, ident in TABLES["gold"].items():
        arr = read_table_arrow(catalog, ident)
        assert arr.num_rows > 0, f"gold.{table} is empty"
        tbl = catalog.load_table(iceberg_ident(ident))
        assert tbl.metadata.format_version == 2
        assert tbl.properties["read.parquet.vectorization.enabled"] == "false"


def test_e2e_dbt_records_metrics_for_every_gold_model(e2e_gold):
    _, catalog, _ = e2e_gold
    metrics = [
        r for r in read_table_arrow(catalog, METRICS_TABLE).to_pylist()
        if r["layer"] == "gold" and r["status"] == "success"
    ]
    recorded = {r["table_name"]: r["row_count"] for r in metrics}
    expected = {t: read_table_arrow(catalog, ident).num_rows for t, ident in TABLES["gold"].items()}
    assert recorded == expected


@pytest.mark.parametrize(
    "table,key",
    [
        ("dim_customer", "customer_sk"),
        ("dim_seller", "seller_sk"),
        ("dim_product", "product_sk"),
        ("dim_device", "device_sk"),
        ("dim_traffic_source", "source_sk"),
        ("dim_click_customer", "customer_sk"),
        ("dim_click_product", "product_sk"),
    ],
)
def test_e2e_gold_dimensions_have_unique_keys_and_unknown_member(e2e_gold, table, key):
    _, catalog, _ = e2e_gold
    rows = read_table_arrow(catalog, table_id("gold", table)).to_pylist()
    keys = [r[key] for r in rows]
    assert len(keys) == len(set(keys))
    assert keys.count(-1) == 1, f"{table} must have exactly one UNKNOWN (-1) member"


def test_e2e_gold_dim_customer_and_dim_date(e2e_gold):
    _, catalog, _ = e2e_gold
    cust_ids = sorted(r["customer_unique_id"] for r in read_table_arrow(catalog, table_id("gold", "dim_customer")).to_pylist())
    assert cust_ids == ["UNKNOWN", "u1", "u2"]

    date_keys = {r["date_sk"] for r in read_table_arrow(catalog, table_id("gold", "dim_date")).to_pylist()}
    assert {20180101, 20181231, 20240101, 20241231} <= date_keys


def test_e2e_gold_fact_orders_and_reviews(e2e_gold):
    _, catalog, _ = e2e_gold
    orders_rows = read_table_arrow(catalog, table_id("gold", "fact_orders")).to_pylist()
    assert len(orders_rows) == 3
    assert all(r["customer_sk"] != -1 and r["product_sk"] != -1 and r["seller_sk"] != -1 for r in orders_rows)
    by_key = {(r["order_id"], r["order_item_id"]): r for r in orders_rows}
    assert by_key[("o1", 1)]["status_category"] == "COMPLETED"
    assert by_key[("o2", 1)]["status_category"] == "IN_PROGRESS"
    assert by_key[("o1", 1)]["total_payment_value"] == pytest.approx(106.67)
    assert by_key[("o1", 2)]["total_payment_value"] == pytest.approx(53.33)
    assert by_key[("o1", 1)]["total_payment_value"] + by_key[("o1", 2)]["total_payment_value"] == pytest.approx(160.0)
    assert by_key[("o1", 1)]["payment_installments"] == 3
    assert by_key[("o1", 1)]["date_sk"] == 20180101

    reviews = _read_dict(catalog, table_id("gold", "fact_reviews"), "review_id")
    assert (reviews["r1"]["is_positive"], reviews["r1"]["is_negative"]) == (1, 0)
    assert (reviews["r2"]["is_positive"], reviews["r2"]["is_negative"]) == (0, 1)


def test_e2e_gold_clickstream_facts_and_dq_cli(e2e_gold):
    _, catalog, base = e2e_gold
    (order,) = read_table_arrow(catalog, table_id("gold", "fact_click_orders")).to_pylist()
    assert order["date_sk"] == 20240101
    assert -1 not in (order["customer_sk"], order["device_sk"], order["source_sk"])

    assert read_table_arrow(catalog, table_id("gold", "fact_sessions")).num_rows == 2
    events = read_table_arrow(catalog, table_id("gold", "fact_clickstream_events")).to_pylist()
    assert len(events) == 2
    assert all(r["session_sk"] != -1 and r["product_sk"] != -1 for r in events)

    reviews = read_table_arrow(catalog, table_id("gold", "fact_click_reviews")).to_pylist()
    assert len(reviews) == 1
    assert reviews[0]["order_sk"] != -1

    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT / "spark" / "app"),
        "ICEBERG_CATALOG_TYPE": "sqlite",
        "ICEBERG_SQL_URI": f"sqlite:///{(base / 'catalog.db').as_posix()}",
        "ICEBERG_WAREHOUSE": (base / "warehouse").as_posix(),
    }
    dq_proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "spark" / "app" / "jobs" / "ops" / "data_quality.py"),
            "--engine",
            "duckdb",
            "--layer",
            "gold",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert dq_proc.returncode == 0, f"Gold DQ CLI failed:\nSTDOUT:\n{dq_proc.stdout}\nSTDERR:\n{dq_proc.stderr}"
