"""Direct database (JDBC) -> Bronze ingestion: metadata, SQL/window helpers, full / incremental / period loads."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest
import yaml
from pyspark.sql.functions import col

from common.connections import (
    CONNECTION_TYPES,
    ConnectionRegistry,
    JdbcConnection,
    KafkaConnection,
    MySqlConnection,
    PostgresConnection,
    SqlServerConnection,
    build_jdbc_connection,
    resolve_connection,
)
from common.engine import build_bronze_jdbc_df
from common.jdbc import (
    build_source_query,
    ingest_jdbc_table,
    period_window,
    quote_identifier,
    sql_literal,
)
from common.metadata import (
    BRONZE_METADATA_COLUMNS,
    BronzeTable,
    JdbcSource,
    LoadSpec,
    MetadataError,
    jdbc_bronze_tables,
    kafka_bronze_tables,
    load_metadata,
)
from common.quality import validate_table
from common.tables import METRICS_TABLE
from common.transforms import CdcDedupTransform
from common.writers import snapshot_ids
from jobs.bronze.jdbc_to_bronze import main as jdbc_cli_main


def _write_yaml(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")


# ---------------------------------------------------------------------------
# Metadata + connections validation (no Spark session)
# ---------------------------------------------------------------------------
def test_jdbc_metadata_loads_and_separates_kafka_and_jdbc(tmp_path):
    _write_yaml(
        tmp_path / "connections.yml",
        {
            "connections": {
                "erp": {
                    "url": "jdbc:postgresql://${ERP_HOST:-localhost}:5432/erp",
                    "user": "${ERP_USER:-app}",
                    "password": "${ERP_PASS}",
                    "driver": "org.postgresql.Driver",
                }
            }
        },
    )
    _write_yaml(
        tmp_path / "bronze" / "kafka_tbl.yml",
        {"table": "kafka_tbl", "source": {"topic": "db.public.kafka_tbl"}, "keys": ["id"], "columns": {"id": "string"}},
    )
    _write_yaml(
        tmp_path / "bronze" / "erp_full.yml",
        {
            "table": "erp_full",
            "source": {"jdbc": {"connection": "erp", "table": "public.invoices"}},
            "load": {"mode": "full"},
            "keys": ["id"],
            "columns": {"id": "int", "amount": "double"},
        },
    )
    _write_yaml(
        tmp_path / "bronze" / "erp_inc.yml",
        {
            "table": "erp_inc",
            "source": {"jdbc": {"connection": "erp", "table": "public.orders", "fetchsize": 5000}},
            "load": {"mode": "incremental", "column": "updated_at", "initial_value": "2025-01-01 00:00:00"},
            "keys": ["id"],
            "columns": {"id": "int", "updated_at": "timestamp"},
        },
    )
    _write_yaml(
        tmp_path / "bronze" / "erp_period.yml",
        {
            "table": "erp_period",
            "source": {"jdbc": {"connection": "erp", "query": "SELECT id, event_ts FROM public.events"}},
            "load": {"mode": "period", "column": "event_ts", "period": "day", "periods": 2},
            "keys": ["id"],
            "columns": {"id": "int", "event_ts": "timestamp"},
        },
    )
    (tmp_path / "silver").mkdir()

    bronze, _ = load_metadata(tmp_path)
    assert set(bronze) == {"kafka_tbl", "erp_full", "erp_inc", "erp_period"}
    assert set(kafka_bronze_tables(tmp_path)) == {"kafka_tbl"}
    assert set(jdbc_bronze_tables(tmp_path)) == {"erp_full", "erp_inc", "erp_period"}

    assert bronze["erp_full"].source_type == "jdbc"
    assert bronze["erp_full"].topic == "erp.public.invoices"
    assert bronze["erp_full"].source_database == "erp"
    assert bronze["erp_inc"].load == LoadSpec(mode="incremental", column="updated_at", initial_value="2025-01-01 00:00:00")
    assert bronze["erp_period"].topic == "erp.query.erp_period"
    assert bronze["erp_period"].load == LoadSpec(mode="period", column="event_ts", period="day", periods=2)


def test_jdbc_metadata_validation_errors(tmp_path):
    _write_yaml(tmp_path / "connections.yml", {"connections": {"pg": {"url": "jdbc:postgresql://pg:5432/db"}}})
    _write_yaml(
        tmp_path / "bronze" / "bad_jdbc.yml",
        {
            "table": "bad_jdbc",
            "source": {"jdbc": {"connection": "missing_conn", "table": "a", "query": "DELETE FROM a;"}},
            "load": {"mode": "incremental", "column": "flag", "period": "century", "periods": 0},
            "columns": {"id": "int", "flag": "boolean"},
        },
    )
    _write_yaml(
        tmp_path / "bronze" / "kafka_with_load.yml",
        {
            "table": "kafka_with_load",
            "source": {"topic": "db.public.t"},
            "load": {"mode": "full"},
            "columns": {"id": "int"},
        },
    )
    (tmp_path / "silver").mkdir()

    with pytest.raises(MetadataError) as exc:
        load_metadata(tmp_path)
    msg = str(exc.value)
    assert "not defined in metadata/connections.yml" in msg
    assert "set exactly one of `table` or `query`" in msg
    assert "single SELECT" in msg
    assert "must be one of" in msg
    assert "load.period must be one of" in msg
    assert "load.periods must be a positive int" in msg
    assert "only supported for JDBC sources" in msg


def test_resolve_connection_expands_env_vars(tmp_path, monkeypatch):
    _write_yaml(
        tmp_path / "connections.yml",
        {
            "connections": {
                "pg": {
                    "url": "jdbc:postgresql://${JDBC_HOST:-postgres}:${JDBC_PORT:-5432}/${JDBC_DB:-orders}",
                    "user": "${JDBC_USER:-postgres}",
                    "password": "${JDBC_SECRET}",
                    "driver": "org.postgresql.Driver",
                    "properties": {"sslmode": "${JDBC_SSL:-disable}"},
                }
            }
        },
    )
    monkeypatch.delenv("JDBC_SECRET", raising=False)
    with pytest.raises(KeyError, match="JDBC_SECRET"):
        resolve_connection("pg", metadata_dir=tmp_path)

    monkeypatch.setenv("JDBC_SECRET", "top-secret")
    monkeypatch.setenv("JDBC_HOST", "db.internal")
    conn = resolve_connection("pg", metadata_dir=tmp_path)
    assert isinstance(conn, PostgresConnection)
    assert conn.url == "jdbc:postgresql://db.internal:5432/orders"
    assert conn.user == "postgres"
    assert conn.password == "top-secret"
    assert conn.properties == {"sslmode": "disable"}
    assert ConnectionRegistry(metadata_dir=tmp_path).names() == ["pg"]


def test_oop_connection_subclasses_and_factory():
    pg = build_jdbc_connection("jdbc:postgresql://pg:5432/db")
    my = build_jdbc_connection("jdbc:mysql://my:3306/db")
    ma = build_jdbc_connection("jdbc:mariadb://my:3306/db")
    ms = build_jdbc_connection("jdbc:sqlserver://ms:1433")
    generic = build_jdbc_connection("jdbc:sqlite::memory:")

    assert isinstance(pg, PostgresConnection) and pg.quote_identifier("id") == '"id"'
    assert isinstance(my, MySqlConnection) and my.quote_identifier("id") == "`id`"
    assert isinstance(ma, MySqlConnection)
    assert isinstance(ms, SqlServerConnection) and ms.quote_identifier("id") == "[id]"
    assert type(generic) is JdbcConnection
    assert set(CONNECTION_TYPES) >= {"jdbc", "postgres", "mysql", "sqlserver", "kafka"}
    assert KafkaConnection("kafka:9092").bootstrap_servers == "kafka:9092"


# ---------------------------------------------------------------------------
# Pure Python SQL & window helpers
# ---------------------------------------------------------------------------
def test_quote_identifier_and_sql_literal():
    assert quote_identifier("order_id", "jdbc:postgresql://pg:5432/db") == '"order_id"'
    assert quote_identifier("order_id", "jdbc:mysql://m:3306/db") == "`order_id`"
    assert quote_identifier("order_id", "jdbc:mariadb://m:3306/db") == "`order_id`"
    assert quote_identifier("order_id", "jdbc:sqlserver://s:1433") == "[order_id]"

    assert sql_literal(42) == "42"
    assert sql_literal("O'Reilly") == "'O''Reilly'"
    assert sql_literal(date(2026, 3, 15)) == "'2026-03-15'"
    assert sql_literal(datetime(2026, 3, 15, 8, 30, 0)) == "'2026-03-15 08:30:00'"


def test_build_source_query_table_and_subquery():
    table_spec = BronzeTable(
        name="t",
        topic="pg.public.orders",
        keys=("id",),
        columns={"id": "int", "ts": "timestamp"},
        jdbc=JdbcSource(connection="pg", table="public.orders"),
    )
    assert build_source_query(table_spec, "jdbc:postgresql://x") == 'SELECT "id", "ts" FROM public.orders'
    assert (
        build_source_query(table_spec, "jdbc:postgresql://x", '"id" > 10')
        == 'SELECT "id", "ts" FROM public.orders WHERE "id" > 10'
    )

    query_spec = BronzeTable(
        name="q",
        topic="pg.query.q",
        keys=("id",),
        columns={"id": "int"},
        jdbc=JdbcSource(connection="pg", query="SELECT id FROM public.orders WHERE active = true"),
    )
    assert (
        build_source_query(query_spec, "jdbc:mysql://x", "`id` >= 1")
        == "SELECT `id` FROM (SELECT id FROM public.orders WHERE active = true) src WHERE `id` >= 1"
    )


def test_period_window_units_and_overrides():
    now = datetime(2026, 3, 18, 14, 35, 12)  # Wednesday

    assert period_window("hour", 1, now=now) == (datetime(2026, 3, 18, 13, 0), datetime(2026, 3, 18, 14, 0))
    assert period_window("day", 1, now=now) == (datetime(2026, 3, 17, 0, 0), datetime(2026, 3, 18, 0, 0))
    assert period_window("day", 3, now=now) == (datetime(2026, 3, 15, 0, 0), datetime(2026, 3, 18, 0, 0))
    # ISO week: Monday 2026-03-16 -> previous week [2026-03-09, 2026-03-16)
    assert period_window("week", 1, now=now) == (datetime(2026, 3, 9, 0, 0), datetime(2026, 3, 16, 0, 0))
    assert period_window("month", 1, now=now) == (datetime(2026, 2, 1, 0, 0), datetime(2026, 3, 1, 0, 0))

    # Month-end clamping (Jan 31 + 1 month -> Feb 28)
    assert period_window("month", 1, start="2026-01-31") == (datetime(2026, 1, 31, 0, 0), datetime(2026, 2, 28, 0, 0))
    # Explicit start + end & tz-aware string conversion to UTC
    assert period_window("day", 1, start="2026-01-01T07:00:00+07:00", end="2026-01-02T00:00:00Z") == (
        datetime(2026, 1, 1, 0, 0),
        datetime(2026, 1, 2, 0, 0),
    )
    with pytest.raises(ValueError, match="empty period window"):
        period_window("day", 1, start="2026-01-05", end="2026-01-05")


def test_jdbc_cli_validation():
    assert jdbc_cli_main(["--mode", "invalid"]) == 1
    assert jdbc_cli_main(["--table", "does_not_exist"]) == 1
    # All example JDBC YAMLs in the repo ship disabled by default -> no-op returns 0
    assert jdbc_cli_main([]) == 0


# ---------------------------------------------------------------------------
# Spark-backed JDBC ingestion modes (full / incremental / period)
# ---------------------------------------------------------------------------
def _spec(name: str, load: LoadSpec) -> BronzeTable:
    return BronzeTable(
        name=name,
        topic=f"erp.public.{name}",
        keys=("id",),
        columns={"id": "int", "val": "string", "event_ts": "timestamp"},
        repartition=2,
        jdbc=JdbcSource(connection="erp", table=f"public.{name}"),
        load=load,
    )


def _metric(spark, table_name: str):
    rows = (
        spark.table(METRICS_TABLE)
        .filter((col("layer") == "bronze") & (col("table_name") == table_name))
        .orderBy("recorded_at")
        .collect()
    )
    return rows[-1]


def test_build_bronze_jdbc_df_matches_debezium_envelope_and_dq(spark, tmp_table):
    spec = _spec("jdbc_env", LoadSpec(mode="full"))
    src = spark.createDataFrame(
        [(1, "alpha", datetime(2026, 1, 1, 10, 0)), (2, "beta", datetime(2026, 1, 1, 11, 0))],
        "id int, val string, event_ts timestamp",
    )
    df = build_bronze_jdbc_df(src, spec, ts_ms=1700000000000, batch_id="jdbc_run_1")
    for meta_col in BRONZE_METADATA_COLUMNS:
        assert meta_col in df.columns

    rows = sorted(df.collect(), key=lambda r: r.after.id)
    assert [r.op for r in rows] == ["r", "r"]
    assert all(r.before is None for r in rows)
    assert all(r.ts_ms == 1700000000000 for r in rows)
    assert all(r._source_topic == "erp.public.jdbc_env" for r in rows)
    assert all(r._kafka_partition is None and r._kafka_offset is None for r in rows)
    assert all(r._batch_id == "jdbc_run_1" for r in rows)

    # Also verify bronze DQ rules pass on a JDBC-loaded table
    res = ingest_jdbc_table(
        spark,
        spec,
        reader=lambda s, t, q: src,
        now=datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc),
        target=tmp_table,
    )
    assert res.row_count == 2
    passed, _ = validate_table(
        spark,
        spec.name,
        table=tmp_table,
        primary_keys=["after.id"],
        rules={
            "Valid CDC op": col("op").isin(["c", "r", "u"]),
            "Has ts_ms": col("ts_ms") > 0,
            "Has after image": col("after").isNotNull(),
        },
        row_filter=col("op") != "d",
        check_duplicates=False,
    )
    assert passed


def test_jdbc_full_load_replaces_table(spark, tmp_table):
    spec = _spec("jdbc_full_unit", LoadSpec(mode="full"))
    queries: list[str] = []

    def make_reader(rows):
        def _reader(s, t, q):
            queries.append(q)
            return s.createDataFrame(rows, "id int, val string, event_ts timestamp")

        return _reader

    r1 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(1, "a", datetime(2026, 1, 1)), (2, "b", datetime(2026, 1, 2))]),
        now=datetime(2026, 1, 3),
        target=tmp_table,
    )
    assert (r1.mode, r1.write_mode, r1.rows_read, r1.row_count) == ("full", "overwrite", 2, 2)
    assert "WHERE" not in queries[-1]

    # Second run drops id=2 and updates id=1 -> full overwrite replaces table completely
    r2 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(1, "a2", datetime(2026, 1, 1))]),
        now=datetime(2026, 1, 4),
        target=tmp_table,
    )
    assert (r2.rows_read, r2.row_count) == (1, 1)
    rows = spark.table(tmp_table).select("after.*").collect()
    assert [(r.id, r.val) for r in rows] == [(1, "a2")]
    metric = _metric(spark, "jdbc_full_unit")
    assert (metric.write_mode, metric.row_count, metric.rows_inserted) == ("overwrite", 1, 1)


def test_jdbc_incremental_load_advances_watermark_and_dedups_in_silver(spark, tmp_table):
    spec = _spec(
        "jdbc_inc_unit",
        LoadSpec(mode="incremental", column="event_ts", initial_value="2026-01-01 00:00:00"),
    )
    queries: list[str] = []

    def make_reader(rows):
        def _reader(s, t, q):
            queries.append(q)
            return s.createDataFrame(rows, "id int, val string, event_ts timestamp")

        return _reader

    # Run 1: initial_value filter (>=)
    r1 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(1, "v1", datetime(2026, 1, 1, 10, 0)), (2, "v1", datetime(2026, 1, 2, 10, 0))]),
        now=datetime(2026, 1, 2, 12, 0),
        target=tmp_table,
    )
    assert (r1.mode, r1.write_mode, r1.rows_read, r1.row_count) == ("incremental", "append", 2, 2)
    assert ">= '2026-01-01 00:00:00'" in queries[-1]

    # Run 2: watermark > 2026-01-02 10:00:00; updates id=2 and inserts id=3
    r2 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(2, "v2", datetime(2026, 1, 3, 9, 0)), (3, "v1", datetime(2026, 1, 3, 10, 0))]),
        now=datetime(2026, 1, 3, 12, 0),
        target=tmp_table,
    )
    assert (r2.rows_read, r2.row_count) == (2, 4)
    assert "> '2026-01-02 10:00:00'" in queries[-1]

    # Run 3: no new rows -> no-op, table stays at 4 rows
    r3 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([]),
        now=datetime(2026, 1, 4, 12, 0),
        target=tmp_table,
    )
    assert (r3.rows_read, r3.row_count) == (0, 4)
    assert "> '2026-01-03 10:00:00'" in queries[-1]

    # Silver CDC dedup picks the latest extracted version of id=2 ("v2")
    deduped = CdcDedupTransform(key_cols=["id"]).apply(spark, spark.table(tmp_table))
    got = {r.id: r.val for r in deduped.collect()}
    assert got == {1: "v1", 2: "v2", 3: "v1"}

    metric = _metric(spark, "jdbc_inc_unit")
    assert (metric.write_mode, metric.row_count, metric.rows_inserted) == ("append", 4, 0)


def test_jdbc_period_load_overwrites_only_target_window(spark, tmp_table):
    spec = _spec("jdbc_period_unit", LoadSpec(mode="period", column="event_ts", period="day", periods=1))
    queries: list[str] = []

    def make_reader(rows):
        def _reader(s, t, q):
            queries.append(q)
            return s.createDataFrame(rows, "id int, val string, event_ts timestamp")

        return _reader

    # Day 1: 2026-01-01 (default window when now=2026-01-02 06:00)
    r1 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(1, "d1_old", datetime(2026, 1, 1, 8, 0)), (2, "d1_drop", datetime(2026, 1, 1, 20, 0))]),
        now=datetime(2026, 1, 2, 6, 0),
        target=tmp_table,
    )
    assert (r1.mode, r1.write_mode, r1.rows_read, r1.row_count) == ("period", "overwrite_window", 2, 2)
    assert ">= '2026-01-01 00:00:00' AND \"event_ts\" < '2026-01-02 00:00:00'" in queries[-1]

    # Day 2: 2026-01-02
    r2 = ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(3, "d2_keep", datetime(2026, 1, 2, 12, 0))]),
        now=datetime(2026, 1, 3, 6, 0),
        target=tmp_table,
    )
    assert (r2.rows_read, r2.row_count) == (1, 3)

    # Backfill / rerun Day 1 with explicit start/end -> replaces ONLY Day 1, keeps Day 2 intact
    r3 = ingest_jdbc_table(
        spark,
        spec,
        start="2026-01-01",
        end="2026-01-02",
        reader=make_reader([(1, "d1_fixed", datetime(2026, 1, 1, 8, 0))]),
        now=datetime(2026, 1, 4, 6, 0),
        target=tmp_table,
    )
    assert (r3.rows_read, r3.row_count) == (1, 2)
    assert len(snapshot_ids(spark, tmp_table)) == 3  # atomic replace: 1 snapshot per run
    got = {(r.id, r.val) for r in spark.table(tmp_table).select("after.*").collect()}
    assert got == {(1, "d1_fixed"), (3, "d2_keep")}

    metric = _metric(spark, "jdbc_period_unit")
    assert (metric.write_mode, metric.row_count, metric.rows_inserted) == ("overwrite_window", 2, 1)

    # Empty backfill window atomically deletes Day 1 while preserving Day 2
    r4 = ingest_jdbc_table(
        spark,
        spec,
        start="2026-01-01",
        end="2026-01-02",
        reader=make_reader([]),
        now=datetime(2026, 1, 4, 6, 0),
        target=tmp_table,
    )
    assert (r4.rows_read, r4.row_count) == (0, 1)
    assert len(snapshot_ids(spark, tmp_table)) == 4
    got_after_empty = {(r.id, r.val) for r in spark.table(tmp_table).select("after.*").collect()}
    assert got_after_empty == {(3, "d2_keep")}


def test_jdbc_period_load_rewrites_mixed_window_file_atomically(spark, tmp_table):
    """A single data file spanning multiple days must be rewritten at row level, not rejected."""
    spec = BronzeTable(
        name="jdbc_period_mixed",
        topic="erp.public.jdbc_period_mixed",
        keys=("id",),
        columns={"id": "int", "val": "string", "event_ts": "timestamp"},
        repartition=1,
        jdbc=JdbcSource(connection="erp", table="public.jdbc_period_mixed"),
        load=LoadSpec(mode="period", column="event_ts", period="day", periods=2),
    )

    def make_reader(rows):
        return lambda s, t, q: s.createDataFrame(rows, "id int, val string, event_ts timestamp")

    # Initial 2-day load writes both Day 1 and Day 2 into one Parquet file (repartition=1)
    r1 = ingest_jdbc_table(
        spark,
        spec,
        start="2026-01-01",
        end="2026-01-03",
        reader=make_reader(
            [
                (1, "d1_old", datetime(2026, 1, 1, 10, 0)),
                (2, "d2_keep", datetime(2026, 1, 2, 10, 0)),
            ]
        ),
        now=datetime(2026, 1, 3, 6, 0),
        target=tmp_table,
    )
    assert (r1.rows_read, r1.row_count) == (2, 2)

    # Single-day backfill must rewrite only Day 1 out of that shared file in one snapshot
    r2 = ingest_jdbc_table(
        spark,
        spec,
        start="2026-01-01",
        end="2026-01-02",
        reader=make_reader([(1, "d1_new", datetime(2026, 1, 1, 10, 0))]),
        now=datetime(2026, 1, 4, 6, 0),
        target=tmp_table,
    )
    assert (r2.rows_read, r2.row_count) == (1, 2)
    assert len(snapshot_ids(spark, tmp_table)) == 2
    got = {(r.id, r.val) for r in spark.table(tmp_table).select("after.*").collect()}
    assert got == {(1, "d1_new"), (2, "d2_keep")}


def test_jdbc_period_backfill_works_on_incremental_created_table(spark, tmp_table):
    """A table initially created via incremental append_rows (accept-any-schema) can run period MERGE."""
    spec = _spec(
        "jdbc_inc_then_period",
        LoadSpec(mode="incremental", column="event_ts", initial_value="2026-01-01 00:00:00"),
    )

    def make_reader(rows):
        return lambda s, t, q: s.createDataFrame(rows, "id int, val string, event_ts timestamp")

    ingest_jdbc_table(
        spark,
        spec,
        reader=make_reader([(1, "inc_v1", datetime(2026, 1, 1, 10, 0)), (2, "inc_keep", datetime(2026, 1, 2, 10, 0))]),
        now=datetime(2026, 1, 2, 12, 0),
        target=tmp_table,
    )
    res = ingest_jdbc_table(
        spark,
        spec,
        mode="period",
        start="2026-01-01",
        end="2026-01-02",
        reader=make_reader([(1, "period_fixed", datetime(2026, 1, 1, 10, 0))]),
        now=datetime(2026, 1, 3, 6, 0),
        target=tmp_table,
    )
    assert (res.mode, res.write_mode, res.rows_read, res.row_count) == ("period", "overwrite_window", 1, 2)
    got = {(r.id, r.val) for r in spark.table(tmp_table).select("after.*").collect()}
    assert got == {(1, "period_fixed"), (2, "inc_keep")}
