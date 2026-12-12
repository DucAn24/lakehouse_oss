"""Direct database (JDBC) -> Bronze ingestion, an alternative to Kafka/Debezium CDC.

A bronze YAML with ``source: {jdbc: {...}}`` and a ``load:`` block is read straight from the source
database via ``common.connections`` (``JdbcConnection`` subclasses) and written to
``lakehouse.bronze.<table>`` in the *same* layout as a Debezium bronze table
(``before`` / ``after`` / ``op`` / ``ts_ms`` + the bronze metadata columns), so silver jobs, DQ
rules and lineage work unchanged whichever way a table is ingested. Every row is a snapshot read
(``op = 'r'``) stamped with the extraction time (``ts_ms``): silver's CDC dedup keeps the most
recently extracted version of each key.

Load modes (``load.mode``, overridable per run with ``--mode``):

  full         SELECT the whole table/query and replace the bronze table (deleted source rows vanish).
  incremental  SELECT rows with ``column > max(after.column)`` already in bronze (first run: everything,
               or ``column >= initial_value``) and append them. Needs a monotonic column
               (``updated_at``, an increasing id...). Source deletes are not detected.
  period       SELECT one window ``start <= column < end`` and replace that window in bronze
               (idempotent reruns / backfills). Default window: the ``periods`` complete
               ``period`` units (hour | day | week | month) before now (UTC); ``--start/--end`` override it.
"""

from __future__ import annotations

import calendar
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col
from pyspark.sql.functions import max as spark_max

from common.catalog import append_rows, create_or_replace
from common.config import CATALOG, get_logger
from common.connections import JdbcConnection, build_jdbc_connection, resolve_connection
from common.engine import build_bronze_jdbc_df
from common.metadata import LOAD_MODES, METADATA_DIR, BronzeTable
from common.metrics import record_metric
from common.tables import TABLES

logger = get_logger("common.jdbc")


# ---------------------------------------------------------------------------
# SQL & window helpers (pure Python, unit-tested without a database)
# ---------------------------------------------------------------------------
def quote_identifier(name: str, url: str = "") -> str:
    """Quote a column for the source dialect (delegates to ``common.connections``)."""
    return build_jdbc_connection(url).quote_identifier(name)


def sql_literal(value: Any) -> str:
    """Render a watermark / window bound as a SQL literal (strings and timestamps are quoted)."""
    return JdbcConnection("").sql_literal(value)


def build_source_query(spec: BronzeTable, url: str = "", where: str | None = None) -> str:
    """SELECT of the declared payload columns from the source table/query, with an optional WHERE."""
    assert spec.jdbc is not None, f"{spec.name} is not a JDBC bronze table"
    conn = build_jdbc_connection(url)
    return conn.build_query(list(spec.columns), table=spec.jdbc.table, query=spec.jdbc.query, where=where)


def _floor(moment: datetime, period: str) -> datetime:
    moment = moment.replace(minute=0, second=0, microsecond=0)
    if period == "hour":
        return moment
    moment = moment.replace(hour=0)
    if period == "day":
        return moment
    if period == "week":
        return moment - timedelta(days=moment.weekday())  # ISO week, Monday 00:00
    return moment.replace(day=1)  # month


def _shift(moment: datetime, period: str, n: int) -> datetime:
    if period == "hour":
        return moment + timedelta(hours=n)
    if period == "day":
        return moment + timedelta(days=n)
    if period == "week":
        return moment + timedelta(weeks=n)
    month_index = moment.year * 12 + moment.month - 1 + n
    year, month = month_index // 12, month_index % 12 + 1
    day = min(moment.day, calendar.monthrange(year, month)[1])
    return moment.replace(year=year, month=month, day=day)


def _parse_bound(value: str | datetime | date) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    parsed = datetime.fromisoformat(str(value).strip().replace("T", " "))
    return parsed.astimezone(timezone.utc).replace(tzinfo=None) if parsed.tzinfo else parsed


def period_window(
    period: str,
    periods: int = 1,
    now: datetime | None = None,
    start: str | datetime | date | None = None,
    end: str | datetime | date | None = None,
) -> tuple[datetime, datetime]:
    """Half-open window [start, end) of a period load.

    Default: the `periods` complete `period` units before `now` (UTC), e.g. day/1 -> yesterday.
    An explicit start and/or end override it (only `start` -> start + periods; only `end` -> end - periods).
    """
    if start is not None and end is not None:
        lo, hi = _parse_bound(start), _parse_bound(end)
    elif start is not None:
        lo = _parse_bound(start)
        hi = _shift(lo, period, periods)
    else:
        hi = _parse_bound(end) if end is not None else _floor(now or datetime.now(timezone.utc).replace(tzinfo=None), period)
        lo = _shift(hi, period, -periods)
    if lo >= hi:
        raise ValueError(f"empty period window: start {lo} must be before end {hi}")
    return lo, hi


# ---------------------------------------------------------------------------
# Spark I/O
# ---------------------------------------------------------------------------
Reader = Callable[[SparkSession, BronzeTable, str], DataFrame]


def read_jdbc(
    spark: SparkSession,
    spec: BronzeTable,
    query: str,
    connection: JdbcConnection | None = None,
) -> DataFrame:
    """Run `query` on the source database of `spec` using its ``JdbcConnection``."""
    conn = connection or resolve_connection(spec.jdbc.connection)
    return conn.read(spark, query=query, fetchsize=spec.jdbc.fetchsize)


def current_watermark(spark: SparkSession, table: str, column: str) -> Any:
    """max(after.<column>) already loaded in the bronze table (None if the table is missing or empty)."""
    if not spark.catalog.tableExists(table):
        return None
    return spark.table(table).select(spark_max(col(f"after.`{column}`"))).first()[0]


def _overwrite_period_window(
    spark: SparkSession,
    bronze_df: DataFrame,
    target: str,
    table_name: str,
    column: str,
    window: tuple[datetime, datetime],
) -> None:
    """Atomically replace rows in ``[window[0], window[1])`` of ``target`` in one Iceberg snapshot."""
    if not spark.catalog.tableExists(target):
        create_or_replace(bronze_df, target)
        return

    # Spark 4.0 skips MergeIntoTable reference resolution when a target table advertises
    # ACCEPT_ANY_SCHEMA (set by append_rows for incremental loads), so clear it if present.
    props = {r[0]: r[1] for r in spark.sql(f"SHOW TBLPROPERTIES {target}").collect()}
    if props.get("write.spark.accept-any-schema", "").lower() == "true":
        spark.sql(f"ALTER TABLE {target} UNSET TBLPROPERTIES ('write.spark.accept-any-schema')")

    lo, hi = window
    col_sql = column.replace("`", "``")
    view = f"_jdbc_period_{table_name}"
    bronze_df.createOrReplaceTempView(view)
    try:
        # Iceberg's DataFrameWriterV2.overwrite(filter) is file-level only and throws
        # ValidationException whenever a file partially matches (unpartitioned tables, multi-day
        # files, or nested struct metrics). MERGE INTO performs row-level copy-on-write in one
        # atomic snapshot; disjoint non-foldable equi-keys keep Spark on a linear hash/sort-merge
        # join while ensuring no target row matches a source row.
        spark.sql(f"""
            MERGE INTO {target} t
            USING {view} s
            ON (CASE WHEN xxhash64(t.after.`{col_sql}`) = 0 THEN -2 ELSE -4 END)
             = (CASE WHEN xxhash64(s.after.`{col_sql}`) = 0 THEN -1 ELSE -3 END)
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE
                AND CAST(t.after.`{col_sql}` AS TIMESTAMP) >= TIMESTAMP {sql_literal(lo)}
                AND CAST(t.after.`{col_sql}` AS TIMESTAMP) < TIMESTAMP {sql_literal(hi)}
                THEN DELETE
        """)
    finally:
        spark.catalog.dropTempView(view)


@dataclass
class LoadResult:
    table: str
    mode: str
    rows_read: int
    row_count: int
    write_mode: str
    detail: str = ""


def ingest_jdbc_table(
    spark: SparkSession,
    spec: BronzeTable,
    mode: str | None = None,
    start: str | None = None,
    end: str | None = None,
    batch_id: str | None = None,
    reader: Reader | None = None,
    connection: JdbcConnection | None = None,
    now: datetime | None = None,
    target: str | None = None,
    metadata_dir: Path = METADATA_DIR,
) -> LoadResult:
    """Load one JDBC bronze table with its YAML load mode (or `mode`) and record pipeline metrics.

    ``connection`` (or ``reader(spark, spec, sql) -> DataFrame``) can be injected for tests; by
    default the connection is resolved from ``metadata/connections.yml``.
    """
    if spec.jdbc is None:
        raise ValueError(f"{spec.name} is not a JDBC bronze table")
    mode = mode or spec.load.mode
    if mode not in LOAD_MODES:
        raise ValueError(f"unknown load mode {mode!r} (expected one of {LOAD_MODES})")
    if mode != "full" and not spec.load.column:
        raise ValueError(f"{spec.name}: mode {mode} needs `load.column` in its YAML")

    started = time.time()
    if now is None:
        extracted_at = datetime.now(timezone.utc).replace(tzinfo=None)
    elif now.tzinfo is not None:
        extracted_at = now.astimezone(timezone.utc).replace(tzinfo=None)
    else:
        extracted_at = now
    target = target or TABLES["bronze"].get(spec.name, f"{CATALOG}.bronze.{spec.name}")

    conn: JdbcConnection
    if reader is None:
        conn = connection or resolve_connection(spec.jdbc.connection, metadata_dir=metadata_dir)

        def _jdbc_reader(s: SparkSession, t: BronzeTable, q: str) -> DataFrame:
            return read_jdbc(s, t, q, conn)

        reader = _jdbc_reader
    else:
        conn = connection or JdbcConnection("")

    column = spec.load.column
    where: str | None = None
    detail = ""
    window: tuple[datetime, datetime] | None = None
    if mode == "incremental":
        watermark = current_watermark(spark, target, column)
        if watermark is not None:
            where = f"{conn.quote_identifier(column)} > {conn.sql_literal(watermark)}"
            detail = f"{column} > {watermark}"
        elif spec.load.initial_value is not None:
            where = f"{conn.quote_identifier(column)} >= {conn.sql_literal(spec.load.initial_value)}"
            detail = f"initial load, {column} >= {spec.load.initial_value}"
        else:
            detail = "initial load, no watermark yet"
    elif mode == "period":
        window = period_window(spec.load.period, spec.load.periods, now=extracted_at, start=start, end=end)
        quoted = conn.quote_identifier(column)
        where = f"{quoted} >= {conn.sql_literal(window[0])} AND {quoted} < {conn.sql_literal(window[1])}"
        detail = f"{window[0]} <= {column} < {window[1]}"

    query = conn.build_query(list(spec.columns), table=spec.jdbc.table, query=spec.jdbc.query, where=where)
    logger.info("[%s] %s load: %s", spec.name, mode, query)
    write_mode = {"full": "overwrite", "incremental": "append", "period": "overwrite_window"}[mode]

    try:
        source_df = reader(spark, spec, query).repartition(spec.repartition)
        bronze_df = build_bronze_jdbc_df(
            source_df,
            spec,
            ts_ms=int(extracted_at.replace(tzinfo=timezone.utc).timestamp() * 1000),
            batch_id=batch_id,
        ).persist()
        try:
            rows_read = bronze_df.count()
            if mode == "full":
                create_or_replace(bronze_df, target)
            elif mode == "incremental":
                if rows_read or not spark.catalog.tableExists(target):
                    append_rows(bronze_df, target)
            else:
                assert window is not None
                _overwrite_period_window(spark, bronze_df, target, spec.name, column, window)
        finally:
            bronze_df.unpersist()
        row_count = spark.table(target).count() if spark.catalog.tableExists(target) else 0
    except Exception as exc:
        record_metric(
            spark,
            "bronze",
            spec.name,
            row_count=-1,
            duration_sec=round(time.time() - started, 2),
            status="failed",
            error_message=str(exc),
            write_mode=write_mode,
        )
        logger.exception("[%s] %s load failed", spec.name, mode)
        raise

    duration = round(time.time() - started, 2)
    record_metric(
        spark,
        "bronze",
        spec.name,
        row_count=row_count,
        duration_sec=duration,
        status="success",
        write_mode=write_mode,
        rows_inserted=rows_read,
    )
    logger.info(
        "[%s] %s load: %d rows read (%s), table now %d rows, %.2fs",
        spec.name,
        mode,
        rows_read,
        detail or "all rows",
        row_count,
        duration,
    )
    return LoadResult(spec.name, mode, rows_read, row_count, write_mode, detail)
