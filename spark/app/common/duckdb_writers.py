"""DuckDB + PyIceberg writers and pipeline metrics tracker (zero PySpark dependency).

Mirrors ``common.writers`` and ``common.metrics`` so DuckDB-executed silver tables record the exact
same schema and semantics in ``lakehouse.monitoring.pipeline_metrics`` and preserve audit metadata
on unchanged rows during MERGE upserts.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog

from common.duckdb_catalog import (
    align_arrow_to_table,
    append_rows_duckdb,
    create_or_replace_duckdb,
    iceberg_ident,
    logical_arrow_signature,
    normalize_arrow_for_iceberg,
    read_table_arrow,
    table_exists,
)
from common.metadata import SILVER_METADATA_COLUMNS
from common.tables import METRICS_TABLE

logger = logging.getLogger(__name__)

# Technical metadata columns excluded from MERGE change detection so no-op reruns keep original audit values.
AUDIT_COLUMNS = SILVER_METADATA_COLUMNS

_METRICS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string()),
        pa.field("layer", pa.string()),
        pa.field("table_name", pa.string()),
        pa.field("row_count", pa.int64()),
        pa.field("duration_sec", pa.float64()),
        pa.field("status", pa.string()),
        pa.field("error_message", pa.string()),
        pa.field("recorded_at", pa.string()),
        pa.field("write_mode", pa.string()),
        pa.field("rows_inserted", pa.int64()),
        pa.field("rows_updated", pa.int64()),
        pa.field("rows_deleted", pa.int64()),
    ]
)


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def record_metric_duckdb(
    catalog: Catalog,
    layer: str,
    table_name: str,
    row_count: int,
    duration_sec: float,
    status: str = "success",
    error_message: str = "",
    *,
    write_mode: str = "overwrite",
    rows_inserted: int | None = None,
    rows_updated: int | None = None,
    rows_deleted: int | None = None,
) -> None:
    """Append a single pipeline metric row to ``METRICS_TABLE`` (never raises)."""
    now = datetime.now(timezone.utc)
    metric_table = pa.Table.from_pydict(
        {
            "run_id": [now.isoformat()],
            "layer": [layer],
            "table_name": [table_name],
            "row_count": [int(row_count)],
            "duration_sec": [float(duration_sec)],
            "status": [status],
            "error_message": [error_message[:500]],
            "recorded_at": [now.strftime("%Y-%m-%d %H:%M:%S")],
            "write_mode": [write_mode],
            "rows_inserted": [rows_inserted],
            "rows_updated": [rows_updated],
            "rows_deleted": [rows_deleted],
        },
        schema=_METRICS_ARROW_SCHEMA,
    )
    try:
        append_rows_duckdb(catalog, metric_table, METRICS_TABLE)
    except Exception:
        logger.warning("Failed to write metric for %s.%s — continuing", layer, table_name, exc_info=True)


def _check_duplicate_keys(con: duckdb.DuckDBPyConnection, view_name: str, keys: list[str], table_name: str) -> None:
    key_list = ", ".join(_q(k) for k in keys)
    (dup_groups,) = con.execute(
        f"SELECT COUNT(*) FROM (SELECT {key_list} FROM {view_name} GROUP BY {key_list} HAVING COUNT(*) > 1)"
    ).fetchall()[0]
    if dup_groups:
        raise ValueError(f"Duplicate source keys detected in {table_name} on {keys} ({dup_groups} duplicate key group(s))")


def _relation_to_arrow(relation: duckdb.DuckDBPyRelation) -> pa.Table:
    result = relation.arrow()
    return result.read_all() if hasattr(result, "read_all") else result


def upsert_with_metrics_duckdb(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    relation: duckdb.DuckDBPyRelation,
    layer: str,
    table_name: str,
    table: str,
    keys: list[str],
) -> int:
    """Sync ``relation`` (full desired table state) into Iceberg ``table`` and record pipeline metrics.

    Mirrors ``common.writers.upsert_with_metrics``:
      - Fails (and records a failed metric) if source has duplicate business keys.
      - Skips writing an empty snapshot when 0 rows were inserted, updated, or deleted.
      - Preserves original audit columns (e.g. ``processed_at``) for unchanged matched rows.
      - Falls back to full overwrite when the target table is missing or its schema changed.
    """
    start = time.time()
    src_view = "_upsert_src"
    tgt_view = "_upsert_tgt"
    try:
        source_arrow = normalize_arrow_for_iceberg(_relation_to_arrow(relation))
        con.register(src_view, source_arrow)
        _check_duplicate_keys(con, src_view, keys, table_name)

        exists = table_exists(catalog, table)
        tbl = catalog.load_table(iceberg_ident(table)) if exists else None
        same_schema = (
            tbl is not None
            and logical_arrow_signature(tbl.schema().as_arrow()) == logical_arrow_signature(source_arrow.schema)
        )

        if same_schema and tbl is not None:
            mode = "merge"
            target_arrow_schema = tbl.schema().as_arrow()
            source_arrow = align_arrow_to_table(source_arrow, target_arrow_schema)
            con.register(src_view, source_arrow)
            target_arrow = tbl.scan().to_arrow()
            con.register(tgt_view, target_arrow)

            columns = list(target_arrow_schema.names)
            tracked = [c for c in columns if c not in AUDIT_COLUMNS]
            on_sql = " AND ".join(f"s.{_q(k)} IS NOT DISTINCT FROM t.{_q(k)}" for k in keys)
            changed_sql = " OR ".join(f"t.{_q(c)} IS DISTINCT FROM s.{_q(c)}" for c in tracked) if tracked else "FALSE"

            inserted, updated, deleted = con.execute(f"""
                WITH s AS (SELECT *, 1 AS _in_src FROM {src_view}),
                     t AS (SELECT *, 1 AS _in_tgt FROM {tgt_view})
                SELECT
                    COALESCE(SUM(CASE WHEN s._in_src IS NOT NULL AND t._in_tgt IS NULL THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN s._in_src IS NOT NULL AND t._in_tgt IS NOT NULL AND ({changed_sql}) THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN s._in_src IS NULL AND t._in_tgt IS NOT NULL THEN 1 ELSE 0 END), 0)
                FROM s
                FULL OUTER JOIN t ON {on_sql}
            """).fetchall()[0]
            counts = {"inserted": int(inserted), "updated": int(updated), "deleted": int(deleted)}

            if not any(counts.values()):
                row_count = target_arrow.num_rows
            else:
                select_cols = ", ".join(
                    f"CASE WHEN s._in_src IS NOT NULL AND t._in_tgt IS NOT NULL AND NOT ({changed_sql}) "
                    f"THEN t.{_q(c)} ELSE s.{_q(c)} END AS {_q(c)}"
                    for c in columns
                )
                merged_rel = con.sql(f"""
                    WITH s AS (SELECT *, 1 AS _in_src FROM {src_view}),
                         t AS (SELECT *, 1 AS _in_tgt FROM {tgt_view})
                    SELECT {select_cols}
                    FROM s
                    FULL OUTER JOIN t ON {on_sql}
                    WHERE s._in_src IS NOT NULL
                """)
                merged_arrow = align_arrow_to_table(_relation_to_arrow(merged_rel), target_arrow_schema)
                with tbl.transaction() as tx:
                    if tbl.properties.get("read.parquet.vectorization.enabled") != "false":
                        tx.set_properties({"read.parquet.vectorization.enabled": "false"})
                    tx.overwrite(merged_arrow)
                row_count = merged_arrow.num_rows
        else:
            mode = "overwrite"
            create_or_replace_duckdb(catalog, source_arrow, table)
            row_count = source_arrow.num_rows
            counts = {"inserted": row_count, "updated": 0, "deleted": 0}

        duration = round(time.time() - start, 2)
        record_metric_duckdb(
            catalog,
            layer,
            table_name,
            row_count,
            duration,
            "success",
            write_mode=mode,
            rows_inserted=counts["inserted"],
            rows_updated=counts["updated"],
            rows_deleted=counts["deleted"],
        )
        logger.info(
            "%s %s.%s — %d rows (+%d ~%d -%d) in %.2fs [duckdb]",
            mode,
            layer,
            table_name,
            row_count,
            counts["inserted"],
            counts["updated"],
            counts["deleted"],
            duration,
        )
        return row_count
    except Exception as exc:
        record_metric_duckdb(
            catalog,
            layer,
            table_name,
            0,
            round(time.time() - start, 2),
            "failed",
            str(exc),
            write_mode="merge",
        )
        raise
    finally:
        for v in (src_view, tgt_view):
            try:
                con.unregister(v)
            except Exception:
                pass


def snapshot_ids_duckdb(catalog: Catalog, table: str) -> list[int]:
    """Snapshot ids of ``table``, oldest first."""
    tbl = catalog.load_table(iceberg_ident(table))
    return [s.snapshot_id for s in sorted(tbl.snapshots(), key=lambda s: s.timestamp_ms)]


def read_changes_duckdb(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    table: str,
    keys: list[str],
    start_snapshot_id: int,
    end_snapshot_id: int | None = None,
) -> duckdb.DuckDBPyRelation:
    """Row-level diff between two Iceberg snapshots (emits ``_change_type`` matching Spark's ``read_changes``)."""
    before_arrow = read_table_arrow(catalog, table, snapshot_id=start_snapshot_id)
    after_arrow = read_table_arrow(catalog, table, snapshot_id=end_snapshot_id)
    con.register("_chg_before", before_arrow)
    con.register("_chg_after", after_arrow)

    columns = list(after_arrow.column_names)
    tracked = [c for c in columns if c not in AUDIT_COLUMNS]
    on_sql = " AND ".join(f"a.{_q(k)} IS NOT DISTINCT FROM b.{_q(k)}" for k in keys)
    changed_sql = " OR ".join(f"a.{_q(c)} IS DISTINCT FROM b.{_q(c)}" for c in tracked) if tracked else "FALSE"

    after_cols = ", ".join(f"a.{_q(c)} AS {_q(c)}" for c in columns)
    before_cols = ", ".join(f"b.{_q(c)} AS {_q(c)}" for c in columns)

    return con.sql(f"""
        WITH b AS (SELECT *, 1 AS _in_b FROM _chg_before),
             a AS (SELECT *, 1 AS _in_a FROM _chg_after)
        SELECT {after_cols}, 'INSERT' AS _change_type
        FROM a LEFT JOIN b ON {on_sql}
        WHERE b._in_b IS NULL
        UNION ALL
        SELECT {before_cols}, 'DELETE' AS _change_type
        FROM b LEFT JOIN a ON {on_sql}
        WHERE a._in_a IS NULL
        UNION ALL
        SELECT {before_cols}, 'UPDATE_BEFORE' AS _change_type
        FROM a INNER JOIN b ON {on_sql}
        WHERE ({changed_sql})
        UNION ALL
        SELECT {after_cols}, 'UPDATE_AFTER' AS _change_type
        FROM a INNER JOIN b ON {on_sql}
        WHERE ({changed_sql})
    """)
