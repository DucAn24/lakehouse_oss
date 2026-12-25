"""DuckDB SQL execution engine for metadata-driven Silver tables (zero PySpark dependency).

Compiles the exact same YAML definitions under ``spark/app/metadata/silver/*.yml`` into DuckDB SQL
(via ``sqlglot`` for Spark -> DuckDB expression transpilation) and writes Iceberg v2 tables through
PyIceberg (``common.duckdb_catalog`` / ``common.duckdb_writers``).
"""

from __future__ import annotations

import importlib
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import sqlglot
from pyiceberg.catalog import Catalog
from sqlglot import exp

from common.config import get_logger
from common.duckdb_catalog import create_duckdb_connection, load_iceberg_catalog, read_table_arrow
from common.duckdb_writers import upsert_with_metrics_duckdb
from common.metadata import (
    METADATA_DIR,
    ColumnSpec,
    CustomTransform,
    Lookup,
    SilverTable,
    TransformStep,
    silver_tables,
)
from common.tables import table_id

logger = get_logger("common.duckdb_engine")

_INT_TARGET_TYPES = frozenset({"INT", "INTEGER", "BIGINT", "LONG", "SMALLINT", "TINYINT", "SHORT", "BYTE"})
_NUMERIC_TARGET_TYPES = _INT_TARGET_TYPES | frozenset({"DOUBLE", "FLOAT", "REAL", "DECIMAL"})


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _col_ref(name: str, alias: str | None = None) -> str:
    parts = ".".join(_q(p) for p in name.split("."))
    return f"{_q(alias)}.{parts}" if alias else parts


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _resolve_batch_id(batch_id: str | None = None) -> str:
    return batch_id or os.environ.get("PIPELINE_BATCH_ID") or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or "manual"


# ---------------------------------------------------------------------------
# Spark -> DuckDB SQL & type translation
# ---------------------------------------------------------------------------
def spark_type_to_duckdb(dtype: str) -> str:
    """Convert a Spark SQL type string (e.g. ``int``, ``decimal(10,2)``) to its DuckDB equivalent."""
    raw = dtype.strip().lower()
    base = raw.split("(", 1)[0]
    params = raw[len(base) :]
    mapping = {
        "string": "VARCHAR",
        "varchar": "VARCHAR",
        "char": "VARCHAR",
        "int": "INTEGER",
        "integer": "INTEGER",
        "long": "BIGINT",
        "bigint": "BIGINT",
        "short": "SMALLINT",
        "smallint": "SMALLINT",
        "tinyint": "TINYINT",
        "byte": "TINYINT",
        "double": "DOUBLE",
        "float": "FLOAT",
        "boolean": "BOOLEAN",
        "bool": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMPTZ",
        "timestamp_ntz": "TIMESTAMP",
        "binary": "BLOB",
        "decimal": "DECIMAL",
    }
    if base in mapping:
        return f"{mapping[base]}{params.upper()}" if base == "decimal" else mapping[base]
    return raw.upper()


def _is_timestamp_type(type_str: str | None) -> bool:
    if not type_str:
        return False
    return "TIMESTAMP" in type_str.upper()


def spark_sql_to_duckdb(sql_expr: str, col_types: dict[str, str] | None = None) -> str:
    """Transpile a Spark SQL expression to DuckDB SQL with semantic fixes.

    Handles:
      - ``CAST(ts_col AS DOUBLE|BIGINT|...)`` -> ``EPOCH(ts_col)`` (DuckDB returns NULL otherwise)
      - 3-arg ``REGEXP_REPLACE(s, pat, repl)`` -> adds ``'g'`` flag for Spark's replace-all semantics
    """
    types_lookup = {k.lower(): v for k, v in (col_types or {}).items()}
    parsed = sqlglot.parse_one(sql_expr, read="spark")

    def _rewrite(node: exp.Expression) -> exp.Expression:
        if isinstance(node, (exp.Cast, exp.TryCast)) and isinstance(node.this, exp.Column):
            target = node.to.sql(dialect="spark").split("(", 1)[0].strip().upper()
            col_type = types_lookup.get(node.this.name.lower())
            if target in _NUMERIC_TARGET_TYPES and _is_timestamp_type(col_type):
                epoch_expr = exp.func("EPOCH", node.this.copy())
                if target in _INT_TARGET_TYPES:
                    return exp.cast(epoch_expr, node.to.copy())
                return epoch_expr
        if isinstance(node, exp.RegexpReplace) and not node.args.get("modifiers") and len(node.expressions) == 0:
            # Spark regexp_replace replaces all matches; DuckDB replaces only the first unless 'g' is passed.
            node.set("modifiers", exp.Literal.string("g"))
        return node

    transformed = parsed.transform(_rewrite)
    return transformed.sql(dialect="duckdb")


# ---------------------------------------------------------------------------
# Column transforms (11 built-ins matching common.metadata.TRANSFORM_NAMES)
# ---------------------------------------------------------------------------
def _tx_trim(x: str) -> str:
    return f"TRIM(CAST({x} AS VARCHAR))"


def _tx_upper(x: str) -> str:
    return f"UPPER(CAST({x} AS VARCHAR))"


def _tx_lower(x: str) -> str:
    return f"LOWER(CAST({x} AS VARCHAR))"


def _tx_initcap(x: str) -> str:
    return (
        f"CASE WHEN {x} IS NULL THEN NULL ELSE "
        f"array_to_string(list_transform(string_split(LOWER(CAST({x} AS VARCHAR)), ' '), "
        f"lambda w: UPPER(w[1]) || w[2:]), ' ') END"
    )


def _tx_collapse_whitespace(x: str) -> str:
    return rf"REGEXP_REPLACE(TRIM(CAST({x} AS VARCHAR)), '\s+', ' ', 'g')"


def _tx_null_if_blank(x: str) -> str:
    return f"CASE WHEN TRIM(CAST({x} AS VARCHAR)) = '' THEN NULL ELSE {x} END"


def _tx_digits_only(x: str) -> str:
    return f"REGEXP_REPLACE(CAST({x} AS VARCHAR), '[^0-9]', '', 'g')"


def _tx_sha256(x: str) -> str:
    return f"CASE WHEN {x} IS NOT NULL THEN sha256(CAST({x} AS VARCHAR)) ELSE NULL END"


def _tx_cdc_timestamp(x: str) -> str:
    return (
        f"CASE WHEN REGEXP_MATCHES(CAST({x} AS VARCHAR), '^[0-9]+$') "
        f"THEN to_timestamp(TRY_CAST({x} AS BIGINT) / 1000.0) "
        f"ELSE TRY_CAST({x} AS TIMESTAMPTZ) END"
    )


def _tx_flexible_timestamp(x: str) -> str:
    txt = f"TRIM(CAST({x} AS VARCHAR))"
    return (
        f"CASE WHEN REGEXP_MATCHES({txt}, '^[0-9]+$') "
        f"THEN to_timestamp(TRY_CAST({txt} AS BIGINT) / 1000.0) "
        f"ELSE COALESCE("
        f"TRY_CAST({txt} AS TIMESTAMPTZ), "
        f"TRY_STRPTIME({txt}, '%Y-%m-%dT%H:%M:%S.%f%z'), "
        f"TRY_STRPTIME({txt}, '%Y-%m-%dT%H:%M:%S%z'), "
        f"TRY_STRPTIME({txt}, '%Y-%m-%dT%H:%M:%S'), "
        f"TRY_STRPTIME({txt}, '%Y-%m-%d %H:%M:%S')"
        f") END"
    )


def _tx_flexible_date(x: str) -> str:
    txt = f"TRIM(REGEXP_REPLACE(CAST({x} AS VARCHAR), '^[\"'']|[\"'']$', '', 'g'))"
    return (
        f"COALESCE("
        f"CAST(TRY_STRPTIME({txt}, '%m/%d/%Y') AS DATE), "
        f"CAST(TRY_STRPTIME({txt}, '%Y-%m-%d') AS DATE), "
        f"CAST(TRY_STRPTIME({txt}, '%Y-%m-%d %H:%M:%S') AS DATE), "
        f"CASE WHEN REGEXP_MATCHES({txt}, '^[0-9]+$') THEN "
        f"CASE WHEN TRY_CAST({txt} AS BIGINT) > 10000000000 "
        f"THEN CAST(to_timestamp(TRY_CAST({txt} AS BIGINT) / 1000.0) AS DATE) "
        f"WHEN TRY_CAST({txt} AS BIGINT) > 1000000 "
        f"THEN CAST(to_timestamp(TRY_CAST({txt} AS BIGINT)) AS DATE) "
        f"ELSE CAST(DATE '1970-01-01' + INTERVAL (TRY_CAST({txt} AS INTEGER)) DAY AS DATE) "
        f"END ELSE NULL END)"
    )


DUCKDB_COLUMN_TRANSFORMS: dict[str, Callable[[str], str]] = {
    "trim": _tx_trim,
    "upper": _tx_upper,
    "lower": _tx_lower,
    "initcap": _tx_initcap,
    "collapse_whitespace": _tx_collapse_whitespace,
    "null_if_blank": _tx_null_if_blank,
    "digits_only": _tx_digits_only,
    "sha256": _tx_sha256,
    "cdc_timestamp": _tx_cdc_timestamp,
    "flexible_timestamp": _tx_flexible_timestamp,
    "flexible_date": _tx_flexible_date,
}


# ---------------------------------------------------------------------------
# Execution context & helpers
# ---------------------------------------------------------------------------
class DuckDBContext:
    """Tracks temporary view names and loads Iceberg tables into a shared DuckDB connection."""

    def __init__(self, con: duckdb.DuckDBPyConnection, catalog: Catalog) -> None:
        self.con = con
        self.catalog = catalog
        self._counter = 0

    def register_rel(self, rel: duckdb.DuckDBPyRelation, prefix: str = "_stage") -> str:
        name = f"{prefix}_{self._counter}"
        self._counter += 1
        rel.create_view(name, replace=True)
        return name

    def read_table(self, layer: str, name: str) -> duckdb.DuckDBPyRelation:
        arrow_tbl = read_table_arrow(self.catalog, table_id(layer, name))
        view_name = f"_src_{layer}_{name}_{self._counter}"
        self._counter += 1
        self.con.register(view_name, arrow_tbl)
        return self.con.sql(f"SELECT * FROM {_q(view_name)}")


def _relation_col_types(rel: duckdb.DuckDBPyRelation) -> dict[str, str]:
    return {col: str(dtype) for col, dtype in zip(rel.columns, rel.types)}


def _eval_column_sql(spec: ColumnSpec, col_types: dict[str, str]) -> str:
    expr_sql = (
        spark_sql_to_duckdb(spec.expr, col_types)
        if spec.expr is not None
        else _q(spec.input_column or spec.name)
    )
    for transform_name in spec.transforms:
        expr_sql = DUCKDB_COLUMN_TRANSFORMS[transform_name](expr_sql)
    if spec.cast is not None:
        expr_sql = f"TRY_CAST({expr_sql} AS {spark_type_to_duckdb(spec.cast)})"
    if spec.map_values is not None:
        whens = " ".join(f"WHEN ({expr_sql}) = {_sql_literal(k)} THEN {_sql_literal(v)}" for k, v in spec.map_values.items())
        default_sql = _sql_literal(spec.map_default)
        expr_sql = f"CASE {whens} ELSE {default_sql} END" if whens else default_sql
    if spec.has_default:
        expr_sql = f"COALESCE({expr_sql}, {_sql_literal(spec.default)})"
    return expr_sql


def _struct_field_names(rel: duckdb.DuckDBPyRelation, struct_col: str) -> list[str]:
    idx = rel.columns.index(struct_col)
    dtype_str = str(rel.types[idx])
    # DuckDB prints struct types as: STRUCT(a VARCHAR, b BIGINT, ...)
    inner = re.sub(r"^STRUCT\((.*)\)$", r"\1", dtype_str, flags=re.DOTALL)
    names: list[str] = []
    depth = 0
    current = []
    for ch in inner:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            part = "".join(current).strip()
            if part:
                names.append(part.split(" ", 1)[0].strip('"'))
            current = []
            continue
        current.append(ch)
    part = "".join(current).strip()
    if part:
        names.append(part.split(" ", 1)[0].strip('"'))
    return names


# ---------------------------------------------------------------------------
# DataFrame transforms (11 built-ins matching common.metadata.DF_TRANSFORM_NAMES)
# ---------------------------------------------------------------------------
def _df_cdc_dedup(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    key_cols: list[str],
    ts_col: str = "ts_ms",
    select_after: bool = True,
    keep_cdc_meta: bool = False,
) -> duckdb.DuckDBPyRelation:
    view = ctx.register_rel(rel)
    cols = set(rel.columns)
    has_offset = "_kafka_offset" in cols
    offset_sel = f', {_q("_kafka_offset")} AS _cdc_offset' if has_offset else ""
    order_parts = ["_cdc_ts_ms DESC"]
    if has_offset:
        order_parts.append("_cdc_offset DESC NULLS LAST")
    order_parts.append("CASE WHEN _cdc_op = 'd' THEN 2 WHEN _cdc_op = 'r' THEN 0 ELSE 1 END DESC")
    order_sql = ", ".join(order_parts)

    if select_after and "before" in cols:
        after_fields = _struct_field_names(rel, "after")
        key_exprs = [f"COALESCE(after.{_q(k)}, before.{_q(k)}) AS _key_{i}" for i, k in enumerate(key_cols)]
        key_names = [f"_key_{i}" for i in range(len(key_cols))]
        payload_exprs = [f"after.{_q(f)} AS {_q(f)}" for f in after_fields]
        meta_out = [", _cdc_op, _cdc_ts_ms"] if keep_cdc_meta else []
        out_cols = ", ".join([_q(f) for f in after_fields]) + "".join(meta_out)
        events_sql = (
            f"SELECT op AS _cdc_op, {_q(ts_col)} AS _cdc_ts_ms{offset_sel}, "
            f"{', '.join(key_exprs)}, {', '.join(payload_exprs)} FROM {_q(view)}"
        )
        return ctx.con.sql(f"""
            SELECT {out_cols}
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY {', '.join(key_names)} ORDER BY {order_sql}) AS _rn
                FROM ({events_sql}) _e
            ) _w
            WHERE _rn = 1 AND _cdc_op <> 'd'
        """)

    if select_after:
        after_fields = _struct_field_names(rel, "after")
        payload_exprs = [f"after.{_q(f)} AS {_q(f)}" for f in after_fields]
        meta_out = ", _cdc_op, _cdc_ts_ms" if keep_cdc_meta else ""
        out_cols = ", ".join(_q(f) for f in after_fields) + meta_out
        return ctx.con.sql(f"""
            SELECT {out_cols}
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY {', '.join(_q(k) for k in key_cols)} ORDER BY {order_sql}) AS _rn
                FROM (
                    SELECT {', '.join(payload_exprs)}, op AS _cdc_op, {_q(ts_col)} AS _cdc_ts_ms{offset_sel}
                    FROM {_q(view)}
                    WHERE op <> 'd'
                ) _e
            ) _w
            WHERE _rn = 1 AND _cdc_op <> 'd'
        """)

    # select_after=False: flat frame, window before filtering deletes so tie-breaks drop deleted keys.
    base_cols = list(rel.columns)
    meta_out = ", _cdc_op, _cdc_ts_ms" if keep_cdc_meta else ""
    out_cols = ", ".join(_q(c) for c in base_cols) + meta_out
    return ctx.con.sql(f"""
        SELECT {out_cols}
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY {', '.join(_q(k) for k in key_cols)} ORDER BY {order_sql}) AS _rn
            FROM (
                SELECT *, op AS _cdc_op, {_q(ts_col)} AS _cdc_ts_ms{offset_sel}
                FROM {_q(view)}
            ) _e
        ) _w
        WHERE _rn = 1 AND _cdc_op <> 'd'
    """)


def _df_dedup(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    keys: list[str],
    order_by: list[str] | None = None,
    descending: bool = True,
) -> duckdb.DuckDBPyRelation:
    view = ctx.register_rel(rel)
    out_cols = ", ".join(_q(c) for c in rel.columns)
    if not order_by:
        return ctx.con.sql(f"""
            SELECT {out_cols}
            FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {', '.join(_q(k) for k in keys)}) AS _dedup_rn FROM {_q(view)}) _w
            WHERE _dedup_rn = 1
        """)
    direction = "DESC NULLS LAST" if descending else "ASC NULLS LAST"
    order_sql = ", ".join(f"{_q(c)} {direction}" for c in order_by)
    return ctx.con.sql(f"""
        SELECT {out_cols}
        FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {', '.join(_q(k) for k in keys)} ORDER BY {order_sql}) AS _dedup_rn FROM {_q(view)}) _w
        WHERE _dedup_rn = 1
    """)


def _df_filter(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, conditions: list[str] | str) -> duckdb.DuckDBPyRelation:
    cond_list = [conditions] if isinstance(conditions, str) else list(conditions)
    if not cond_list:
        return rel
    view = ctx.register_rel(rel)
    col_types = _relation_col_types(rel)
    where_sql = " AND ".join(f"({spark_sql_to_duckdb(c, col_types)})" for c in cond_list)
    return ctx.con.sql(f"SELECT * FROM {_q(view)} WHERE {where_sql}")


def _df_drop_nulls(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, columns: list[str], how: str = "any") -> duckdb.DuckDBPyRelation:
    if not columns:
        return rel
    view = ctx.register_rel(rel)
    joiner = " AND " if how == "any" else " OR "
    cond = joiner.join(f"{_q(c)} IS NOT NULL" for c in columns)
    return ctx.con.sql(f"SELECT * FROM {_q(view)} WHERE {cond}")


def _df_fill_nulls(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, values: dict[str, Any]) -> duckdb.DuckDBPyRelation:
    view = ctx.register_rel(rel)
    exprs = [
        f"COALESCE({_q(c)}, {_sql_literal(values[c])}) AS {_q(c)}" if c in values else _q(c)
        for c in rel.columns
    ]
    return ctx.con.sql(f"SELECT {', '.join(exprs)} FROM {_q(view)}")


def _df_rename(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, mapping: dict[str, str]) -> duckdb.DuckDBPyRelation:
    view = ctx.register_rel(rel)
    exprs = [f"{_q(c)} AS {_q(mapping[c])}" if c in mapping else _q(c) for c in rel.columns]
    return ctx.con.sql(f"SELECT {', '.join(exprs)} FROM {_q(view)}")


def _df_drop_columns(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, columns: list[str]) -> duckdb.DuckDBPyRelation:
    drop_set = set(columns)
    keep = [_q(c) for c in rel.columns if c not in drop_set]
    view = ctx.register_rel(rel)
    return ctx.con.sql(f"SELECT {', '.join(keep)} FROM {_q(view)}")


def _df_clip_range(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    column: str,
    min_value: float | int | None = None,
    max_value: float | int | None = None,
    null_if_out_of_range: bool = False,
) -> duckdb.DuckDBPyRelation:
    view = ctx.register_rel(rel)
    qcol = _q(column)
    if null_if_out_of_range:
        checks = []
        if min_value is not None:
            checks.append(f"{qcol} >= {_sql_literal(min_value)}")
        if max_value is not None:
            checks.append(f"{qcol} <= {_sql_literal(max_value)}")
        cond = " AND ".join(checks) if checks else "TRUE"
        out_expr = f"CASE WHEN {qcol} IS NULL OR ({cond}) THEN {qcol} ELSE NULL END"
    else:
        out_expr = qcol
        if min_value is not None:
            out_expr = f"CASE WHEN {out_expr} < {_sql_literal(min_value)} THEN {_sql_literal(min_value)} ELSE {out_expr} END"
        if max_value is not None:
            out_expr = f"CASE WHEN {out_expr} > {_sql_literal(max_value)} THEN {_sql_literal(max_value)} ELSE {out_expr} END"
    exprs = [f"{out_expr} AS {qcol}" if c == column else _q(c) for c in rel.columns]
    return ctx.con.sql(f"SELECT {', '.join(exprs)} FROM {_q(view)}")


def _df_aggregate(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    group_by: list[str],
    aggs: dict[str, str],
) -> duckdb.DuckDBPyRelation:
    view = ctx.register_rel(rel)
    col_types = _relation_col_types(rel)
    group_cols = [_q(c) for c in group_by]
    agg_exprs = [f"{spark_sql_to_duckdb(sql, col_types)} AS {_q(alias)}" for alias, sql in aggs.items()]
    select_sql = ", ".join(group_cols + agg_exprs)
    group_sql = f" GROUP BY {', '.join(group_cols)}" if group_cols else ""
    return ctx.con.sql(f"SELECT {select_sql} FROM {_q(view)}{group_sql}")


def _df_merge(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    source: str,
    join_on: dict[str, str],
    layer: str = "bronze",
    how: str = "left",
    select_cols: list[str] | None = None,
    cdc_keys: list[str] | None = None,
    broadcast_right: bool = False,
    drop_right_keys: bool = True,
) -> duckdb.DuckDBPyRelation:
    del broadcast_right  # DuckDB picks join strategy automatically
    right = ctx.read_table(layer, source)
    if layer == "bronze":
        if cdc_keys:
            right = _df_cdc_dedup(ctx, right, key_cols=list(cdc_keys))
        elif "after" in right.columns:
            rview = ctx.register_rel(right)
            after_fields = _struct_field_names(right, "after")
            right = ctx.con.sql(
                f"SELECT {', '.join(f'after.{_q(f)} AS {_q(f)}' for f in after_fields)} FROM {_q(rview)} WHERE op <> 'd'"
            )
    if select_cols is not None:
        needed = list(dict.fromkeys([*select_cols, *join_on.values()]))
        rview = ctx.register_rel(right)
        right = ctx.con.sql(f"SELECT {', '.join(_q(c) for c in needed)} FROM {_q(rview)}")

    left_view = ctx.register_rel(rel, "_left")
    right_view = ctx.register_rel(right, "_right")
    join_type = how.upper().replace("_", " ")
    on_sql = " AND ".join(f"_l.{_q(lk)} = _r.{_q(rk)}" for lk, rk in join_on.items())
    right_drop = set(join_on.values()) if drop_right_keys else set()
    select_parts = [f"_l.{_q(c)}" for c in rel.columns] + [f"_r.{_q(c)}" for c in right.columns if c not in right_drop]
    return ctx.con.sql(
        f"SELECT {', '.join(select_parts)} FROM {_q(left_view)} _l {join_type} JOIN {_q(right_view)} _r ON {on_sql}"
    )


def _df_union(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    source: str,
    layer: str = "silver",
    allow_missing_columns: bool = True,
    dedup_keys: list[str] | None = None,
) -> duckdb.DuckDBPyRelation:
    other = ctx.read_table(layer, source)
    left_view = ctx.register_rel(rel, "_u1")
    right_view = ctx.register_rel(other, "_u2")
    if allow_missing_columns:
        all_cols = list(dict.fromkeys([*rel.columns, *other.columns]))
        left_set, right_set = set(rel.columns), set(other.columns)
        l_sel = ", ".join(_q(c) if c in left_set else f"NULL AS {_q(c)}" for c in all_cols)
        r_sel = ", ".join(_q(c) if c in right_set else f"NULL AS {_q(c)}" for c in all_cols)
        unioned = ctx.con.sql(f"SELECT {l_sel} FROM {_q(left_view)} UNION ALL SELECT {r_sel} FROM {_q(right_view)}")
    else:
        unioned = ctx.con.sql(f"SELECT * FROM {_q(left_view)} UNION ALL BY NAME SELECT * FROM {_q(right_view)}")
    if dedup_keys:
        return _df_dedup(ctx, unioned, keys=list(dedup_keys))
    return unioned


DUCKDB_DF_TRANSFORMS: dict[str, Callable[..., duckdb.DuckDBPyRelation]] = {
    "cdc_dedup": _df_cdc_dedup,
    "dedup": _df_dedup,
    "merge": _df_merge,
    "filter": _df_filter,
    "drop_nulls": _df_drop_nulls,
    "fill_nulls": _df_fill_nulls,
    "rename": _df_rename,
    "drop_columns": _df_drop_columns,
    "clip_range": _df_clip_range,
    "union": _df_union,
    "aggregate": _df_aggregate,
}


# ---------------------------------------------------------------------------
# Custom enrichments
# ---------------------------------------------------------------------------
def _duckdb_geolocation_enrichment(
    ctx: DuckDBContext,
    rel: duckdb.DuckDBPyRelation,
    zip_col: str,
    lat_col: str,
    lng_col: str,
    source_table: str = "olist_geolocation",
) -> duckdb.DuckDBPyRelation:
    geo_raw = ctx.read_table("bronze", source_table)
    geo_view = ctx.register_rel(geo_raw, "_geo_raw")
    main_view = ctx.register_rel(rel, "_geo_main")
    main_cols = ", ".join(f"_m.{_q(c)}" for c in rel.columns)
    return ctx.con.sql(f"""
        WITH geo_typed AS (
            SELECT
                TRIM(after.geolocation_zip_code_prefix) AS zip_code_prefix,
                TRY_CAST(after.geolocation_lat AS DOUBLE) AS latitude,
                TRY_CAST(after.geolocation_lng AS DOUBLE) AS longitude,
                UPPER(TRIM(after.geolocation_city)) AS geo_city,
                UPPER(TRIM(after.geolocation_state)) AS geo_state
            FROM {_q(geo_view)}
            WHERE op <> 'd'
        ),
        geo_filtered AS (
            SELECT *
            FROM geo_typed
            WHERE zip_code_prefix IS NOT NULL
              AND latitude BETWEEN -90 AND 90
              AND longitude BETWEEN -180 AND 180
        ),
        geo_agg AS (
            SELECT
                zip_code_prefix,
                geo_city,
                geo_state,
                ROUND(AVG(latitude), 6) AS avg_latitude,
                ROUND(AVG(longitude), 6) AS avg_longitude
            FROM geo_filtered
            GROUP BY zip_code_prefix, geo_city, geo_state
            QUALIFY ROW_NUMBER() OVER (PARTITION BY zip_code_prefix ORDER BY avg_latitude) = 1
        )
        SELECT {main_cols}, _g.avg_latitude AS {_q(lat_col)}, _g.avg_longitude AS {_q(lng_col)}
        FROM {_q(main_view)} _m
        LEFT JOIN geo_agg _g ON _m.{_q(zip_col)} = _g.zip_code_prefix
    """)


DUCKDB_CUSTOM_TRANSFORMS: dict[str, Callable[..., duckdb.DuckDBPyRelation]] = {
    "common.enrichments.GeolocationEnrichment": _duckdb_geolocation_enrichment,
    "common.enrichments.add_geolocation": _duckdb_geolocation_enrichment,
}


def _apply_custom_transform(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, step: CustomTransform) -> duckdb.DuckDBPyRelation:
    fn = DUCKDB_CUSTOM_TRANSFORMS.get(step.function)
    if fn is not None:
        return fn(ctx, rel, **step.params)
    module_name, attr_name = step.function.rsplit(".", 1)
    try:
        target = getattr(importlib.import_module(module_name), attr_name)
    except Exception as exc:
        raise NotImplementedError(
            f"Custom transform {step.function!r} has no DuckDB implementation and could not be imported ({exc}). "
            f"Add an apply_duckdb(ctx, rel, **params) hook or set `engine: spark` on this silver table."
        ) from exc
    if hasattr(target, "apply_duckdb"):
        return target.apply_duckdb(ctx, rel, **step.params)
    raise NotImplementedError(
        f"Custom transform {step.function!r} does not implement DuckDB execution. "
        f"Add an apply_duckdb(ctx, rel, **params) method or set `engine: spark` on this silver table."
    )


# ---------------------------------------------------------------------------
# Silver pipeline builder & runner
# ---------------------------------------------------------------------------
def _apply_lookup(ctx: DuckDBContext, rel: duckdb.DuckDBPyRelation, step: Lookup) -> duckdb.DuckDBPyRelation:
    raw = ctx.read_table("bronze", step.source)
    if step.keys:
        deduped = _df_cdc_dedup(ctx, raw, key_cols=list(step.keys))
    else:
        rview = ctx.register_rel(raw, "_lkp_raw")
        after_fields = _struct_field_names(raw, "after")
        deduped = ctx.con.sql(
            f"SELECT {', '.join(f'after.{_q(f)} AS {_q(f)}' for f in after_fields)} FROM {_q(rview)} WHERE op <> 'd'"
        )
    dview = ctx.register_rel(deduped, "_lkp_dedup")
    col_types = _relation_col_types(deduped)
    proj_exprs = [f"{_eval_column_sql(c, col_types)} AS {_q(c.name)}" for c in step.columns]
    projected = ctx.con.sql(f"SELECT {', '.join(proj_exprs)} FROM {_q(dview)}")
    pview = ctx.register_rel(projected, "_lkp_proj")
    non_null = " AND ".join(f"{_q(right)} IS NOT NULL" for right in step.join_on.values())
    filtered_lkp = ctx.con.sql(f"SELECT * FROM {_q(pview)} WHERE {non_null}")
    lkp_view = ctx.register_rel(filtered_lkp, "_lkp")

    main_view = ctx.register_rel(rel, "_main")
    join_keys = set(step.join_on.values())
    on_sql = " AND ".join(f"_m.{_q(lk)} = _r.{_q(rk)}" for lk, rk in step.join_on.items())
    select_parts = [f"_m.{_q(c)}" for c in rel.columns] + [f"_r.{_q(c.name)}" for c in step.columns if c.name not in join_keys]
    return ctx.con.sql(f"SELECT {', '.join(select_parts)} FROM {_q(main_view)} _m LEFT JOIN {_q(lkp_view)} _r ON {on_sql}")


def build_silver_relation(
    ctx: DuckDBContext,
    spec: SilverTable,
    batch_id: str | None = None,
) -> duckdb.DuckDBPyRelation:
    """Build the full silver DuckDB relation (business + standard metadata columns) from its YAML spec."""
    rel = ctx.read_table("bronze", spec.source)
    rel = _df_cdc_dedup(ctx, rel, key_cols=list(spec.cdc_keys), keep_cdc_meta=True)

    # Project columns + _cdc_op, _cdc_ts_ms
    view = ctx.register_rel(rel, "_proj_src")
    col_types = _relation_col_types(rel)
    proj_exprs = [f"{_eval_column_sql(c, col_types)} AS {_q(c.name)}" for c in spec.columns]
    proj_exprs.extend([_q("_cdc_op"), _q("_cdc_ts_ms")])
    rel = ctx.con.sql(f"SELECT {', '.join(proj_exprs)} FROM {_q(view)}")

    # Row filters
    if spec.filters:
        rel = _df_filter(ctx, rel, list(spec.filters))

    # Enrichments
    for step in spec.enrich:
        if isinstance(step, Lookup):
            rel = _apply_lookup(ctx, rel, step)
        elif isinstance(step, TransformStep):
            rel = DUCKDB_DF_TRANSFORMS[step.name](ctx, rel, **step.params)
        else:
            rel = _apply_custom_transform(ctx, rel, step)

    # Derived columns: evaluated one at a time so later columns can reference earlier ones and replace in place.
    for col_spec in spec.derived:
        dview = ctx.register_rel(rel, "_derived")
        d_types = _relation_col_types(rel)
        expr_sql = _eval_column_sql(col_spec, d_types)
        if col_spec.name in rel.columns:
            select_parts = [
                f"{expr_sql} AS {_q(col_spec.name)}" if c == col_spec.name else _q(c)
                for c in rel.columns
            ]
        else:
            select_parts = [_q(c) for c in rel.columns] + [f"{expr_sql} AS {_q(col_spec.name)}"]
        rel = ctx.con.sql(f"SELECT {', '.join(select_parts)} FROM {_q(dview)}")

    # Standard silver metadata columns
    mview = ctx.register_rel(rel, "_meta_src")
    business_cols = [c for c in rel.columns if c not in ("_cdc_op", "_cdc_ts_ms")]
    biz_select = ", ".join(_q(c) for c in business_cols)
    hash_expr = f"CAST(hash({biz_select}) >> 1 AS BIGINT)" if business_cols else "CAST(0 AS BIGINT)"
    resolved_batch = _resolve_batch_id(batch_id)
    return ctx.con.sql(f"""
        SELECT
            {biz_select},
            CURRENT_TIMESTAMP AS processed_at,
            {_sql_literal(spec.source)} AS _source_table,
            _cdc_op,
            _cdc_ts_ms,
            {hash_expr} AS _record_hash,
            CAST({_sql_literal(resolved_batch)} AS VARCHAR) AS _batch_id
        FROM {_q(mview)}
    """)


def run_silver_duckdb(
    table_name: str,
    batch_id: str | None = None,
    metadata_dir: Path = METADATA_DIR,
    *,
    con: duckdb.DuckDBPyConnection | None = None,
    catalog: Catalog | None = None,
) -> int:
    """Execute one metadata-driven silver table with DuckDB and write it to Iceberg via PyIceberg."""
    specs = silver_tables(metadata_dir)
    if table_name not in specs:
        raise KeyError(f"Unknown silver table: {table_name}")
    spec = specs[table_name]

    owns_con = con is None
    active_con = con if con is not None else create_duckdb_connection()
    active_catalog = catalog if catalog is not None else load_iceberg_catalog()
    try:
        ctx = DuckDBContext(active_con, active_catalog)
        rel = build_silver_relation(ctx, spec, batch_id=batch_id)
        return upsert_with_metrics_duckdb(
            active_con,
            active_catalog,
            rel,
            "silver",
            spec.name,
            table_id("silver", spec.name),
            list(spec.keys),
        )
    finally:
        if owns_con:
            active_con.close()


def _arrow_table_from_relation(rel: duckdb.DuckDBPyRelation) -> pa.Table:
    result = rel.arrow()
    return result.read_all() if hasattr(result, "read_all") else result


def _validate_registry_parity() -> None:
    """No-op helper kept for documentation clarity; checked in unit tests."""
    _ = re.compile(r".")
