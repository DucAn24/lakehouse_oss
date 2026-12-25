"""DuckDB + PyIceberg catalog helpers (zero PySpark dependency).

Shares the exact same Polaris REST catalog (`lakehouse`) and Iceberg v2 tables as Spark and
Trino/dbt. Also supports a local SQLite-backed PyIceberg ``SqlCatalog`` (``ICEBERG_CATALOG_TYPE=sql``
or ``sqlite``) for unit and end-to-end tests without Java or Docker.
"""

from __future__ import annotations

import logging
import os
import re
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import TableAlreadyExistsError
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IcebergType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
    TimestamptzType,
)

from common.config import CATALOG, S3_ACCESS_KEY, S3_ENDPOINT, S3_REGION, S3_SECRET_KEY

logger = logging.getLogger(__name__)

# Iceberg spec v2: readable and writable by every engine in the stack (Spark, Trino, PyIceberg, DuckDB).
# PyIceberg/PyArrow writes Parquet v2 boolean columns with RLE encoding, which Spark's Iceberg
# vectorized Parquet reader rejects; disabling vectorization on PyIceberg-written tables keeps
# cross-engine reads (Spark, Trino, DuckDB) working seamlessly.
TABLE_PROPERTIES: dict[str, str] = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "read.parquet.vectorization.enabled": "false",
}

_WIN_FILE_URI = re.compile(r"^file:///([A-Za-z]:/.*)$")


def _normalize_local_warehouse(warehouse: str) -> str:
    """Normalize local warehouse path for PyArrow LocalFileSystem (fixes Windows ``file:///C:/...``)."""
    decoded = unquote(warehouse)
    match = _WIN_FILE_URI.match(decoded)
    if match:
        return match.group(1)
    if decoded.startswith("file://") and re.match(r"^file://[A-Za-z]:/", decoded):
        return decoded[len("file://") :]
    return warehouse


def create_duckdb_connection(
    *,
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_directory: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection configured for deterministic UTC lakehouse ETL."""
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")

    mem = memory_limit or os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB")
    con.execute(f"SET memory_limit = '{mem}'")

    num_threads = int(threads if threads is not None else os.environ.get("DUCKDB_THREADS", "2"))
    con.execute(f"SET threads = {num_threads}")

    spill_dir = temp_directory or os.environ.get(
        "DUCKDB_TEMP_DIRECTORY",
        str(Path(tempfile.gettempdir()) / "duckdb_spill"),
    )
    Path(spill_dir).mkdir(parents=True, exist_ok=True)
    escaped_spill = str(Path(spill_dir).as_posix()).replace("'", "''")
    con.execute(f"SET temp_directory = '{escaped_spill}'")
    return con


def load_iceberg_catalog() -> Catalog:
    """Load the shared Iceberg catalog from environment variables at call time.

    ICEBERG_CATALOG_TYPE=rest (default): Apache Polaris REST catalog with client's own S3 keys.
    ICEBERG_CATALOG_TYPE=sql|sqlite: local SQLite-backed PyIceberg SqlCatalog (ICEBERG_SQL_URI + ICEBERG_WAREHOUSE).
    """
    env = os.environ
    catalog_type = env.get("ICEBERG_CATALOG_TYPE", "rest").strip().lower()
    if catalog_type in ("sql", "sqlite"):
        return SqlCatalog(
            CATALOG,
            uri=env["ICEBERG_SQL_URI"],
            warehouse=_normalize_local_warehouse(env["ICEBERG_WAREHOUSE"]),
        )
    if catalog_type != "rest":
        raise ValueError(f"Unsupported ICEBERG_CATALOG_TYPE for DuckDB engine: {catalog_type!r} (expected rest|sql|sqlite)")
    return load_catalog(
        CATALOG,
        **{
            "type": "rest",
            "uri": env.get("POLARIS_URI", "http://polaris:8181/api/catalog"),
            "warehouse": CATALOG,
            "credential": f"{env.get('POLARIS_CLIENT_ID', 'root')}:{env.get('POLARIS_CLIENT_SECRET', '')}",
            "scope": "PRINCIPAL_ROLE:ALL",
            # Polaris vends no credentials (stsUnavailable); empty header disables delegation.
            "header.X-Iceberg-Access-Delegation": "",
            "s3.endpoint": env.get("S3_ENDPOINT", S3_ENDPOINT),
            "s3.path-style-access": "true",
            "s3.access-key-id": env.get("AWS_ACCESS_KEY_ID", S3_ACCESS_KEY),
            "s3.secret-access-key": env.get("AWS_SECRET_ACCESS_KEY", S3_SECRET_KEY),
            "s3.region": env.get("AWS_REGION", S3_REGION),
        },
    )


def iceberg_ident(table: str) -> str:
    """Strip leading `<catalog>.` prefix so `lakehouse.silver.olist_orders` -> `silver.olist_orders`."""
    parts = table.split(".")
    if len(parts) == 3:
        return f"{parts[1]}.{parts[2]}"
    return table


def namespace_of(table: str) -> str:
    """Return the namespace component of `<catalog>.<namespace>.<table>` or `<namespace>.<table>`."""
    ident = iceberg_ident(table)
    return ident.rsplit(".", 1)[0]


def ensure_namespace(catalog: Catalog, table: str) -> None:
    catalog.create_namespace_if_not_exists(namespace_of(table))


def table_exists(catalog: Catalog, table: str) -> bool:
    return catalog.table_exists(iceberg_ident(table))


def read_table_arrow(catalog: Catalog, table: str, snapshot_id: int | None = None) -> pa.Table:
    tbl = catalog.load_table(iceberg_ident(table))
    scan = tbl.scan(snapshot_id=snapshot_id) if snapshot_id is not None else tbl.scan()
    return scan.to_arrow()


def register_iceberg_table(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    table: str,
    view_name: str,
    snapshot_id: int | None = None,
) -> str:
    """Read an Iceberg table via PyIceberg into Arrow and register it as a DuckDB view."""
    arrow_tbl = read_table_arrow(catalog, table, snapshot_id=snapshot_id)
    con.register(view_name, arrow_tbl)
    return view_name


# ---------------------------------------------------------------------------
# Arrow / Iceberg schema helpers
# ---------------------------------------------------------------------------
def _normalize_arrow_type(dtype: pa.DataType) -> pa.DataType:
    if pa.types.is_null(dtype):
        return pa.string()
    if pa.types.is_uint64(dtype) or pa.types.is_uint32(dtype):
        return pa.int64()
    if pa.types.is_uint16(dtype) or pa.types.is_uint8(dtype):
        return pa.int32()
    if pa.types.is_timestamp(dtype) and dtype.unit != "us":
        return pa.timestamp("us", tz=dtype.tz)
    if pa.types.is_struct(dtype):
        return pa.struct([pa.field(f.name, _normalize_arrow_type(f.type), nullable=f.nullable) for f in dtype])
    if pa.types.is_list(dtype):
        return pa.list_(_normalize_arrow_type(dtype.value_type))
    if pa.types.is_large_list(dtype):
        return pa.list_(_normalize_arrow_type(dtype.value_type))
    return dtype


def _cast_array(arr: pa.Array | pa.ChunkedArray, target_type: pa.DataType) -> pa.Array | pa.ChunkedArray:
    if arr.type == target_type:
        return arr
    if pa.types.is_struct(arr.type) and pa.types.is_struct(target_type):
        if isinstance(arr, pa.ChunkedArray):
            arr = arr.combine_chunks()
        children = []
        for field in target_type:
            child = arr.field(field.name)
            children.append(_cast_array(child, field.type))
        return pa.StructArray.from_arrays(children, fields=list(target_type), mask=arr.is_null())
    if pa.types.is_timestamp(arr.type) and pa.types.is_timestamp(target_type):
        # Align timezone-naive <-> UTC-aware cleanly (values are already UTC in our DuckDB session).
        if arr.type.tz is None and target_type.tz is not None:
            return pa.compute.assume_timezone(arr.cast(pa.timestamp("us")), target_type.tz)
        if arr.type.tz is not None and target_type.tz is None:
            return arr.cast(pa.timestamp("us", tz="UTC")).cast(pa.timestamp("us"))
    return arr.cast(target_type)


def normalize_arrow_for_iceberg(arrow_table: pa.Table) -> pa.Table:
    """Convert Arrow column types that PyIceberg rejects (e.g. null, uint*, non-us timestamps)."""
    new_arrays = []
    new_fields = []
    changed = False
    for field in arrow_table.schema:
        target_type = _normalize_arrow_type(field.type)
        col = arrow_table.column(field.name)
        if target_type != field.type:
            col = _cast_array(col, target_type)
            changed = True
        new_arrays.append(col)
        new_fields.append(pa.field(field.name, target_type, nullable=True))
    if not changed and all(f.nullable for f in arrow_table.schema):
        return arrow_table
    return pa.Table.from_arrays(new_arrays, schema=pa.schema(new_fields))


def _logical_type_str(dtype: pa.DataType) -> str:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "string"
    if pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_int32(dtype):
        return "int"
    if pa.types.is_int64(dtype):
        return "long"
    if pa.types.is_float32(dtype):
        return "float"
    if pa.types.is_float64(dtype):
        return "double"
    if pa.types.is_boolean(dtype):
        return "boolean"
    if pa.types.is_date(dtype):
        return "date"
    if pa.types.is_timestamp(dtype):
        return "timestamptz" if dtype.tz else "timestamp"
    if pa.types.is_decimal(dtype):
        return f"decimal({dtype.precision},{dtype.scale})"
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return "binary"
    if pa.types.is_struct(dtype):
        inner = ",".join(f"{f.name}:{_logical_type_str(f.type)}" for f in dtype)
        return f"struct<{inner}>"
    return str(dtype)


def logical_arrow_signature(schema: pa.Schema) -> list[tuple[str, str]]:
    """Normalized column `(name, logical_type)` signature for schema comparison across engines."""
    return [(field.name, _logical_type_str(field.type)) for field in schema]


def _arrow_type_to_iceberg(dtype: pa.DataType) -> IcebergType:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return StringType()
    if pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_int32(dtype):
        return IntegerType()
    if pa.types.is_int64(dtype):
        return LongType()
    if pa.types.is_float32(dtype):
        return FloatType()
    if pa.types.is_float64(dtype):
        return DoubleType()
    if pa.types.is_boolean(dtype):
        return BooleanType()
    if pa.types.is_date(dtype):
        return DateType()
    if pa.types.is_timestamp(dtype):
        return TimestamptzType() if dtype.tz else TimestampType()
    if pa.types.is_decimal(dtype):
        return DecimalType(dtype.precision, dtype.scale)
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return BinaryType()
    raise TypeError(f"Unsupported Arrow type for Iceberg schema evolution: {dtype}")


def align_arrow_to_table(arrow_table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """Reorder and cast ``arrow_table`` columns to match ``target_schema`` (preserving field_id metadata)."""
    arrays = []
    for field in target_schema:
        col = arrow_table.column(field.name)
        arrays.append(_cast_array(col, field.type))
    return pa.Table.from_arrays(arrays, schema=target_schema)


# ---------------------------------------------------------------------------
# Iceberg writers
# ---------------------------------------------------------------------------
def create_or_replace_duckdb(
    catalog: Catalog,
    arrow_table: pa.Table,
    table: str,
    properties: dict[str, str] | None = None,
) -> None:
    """Create or replace an Iceberg v2 table with ``arrow_table`` (atomic schema evolution on change)."""
    norm = normalize_arrow_for_iceberg(arrow_table)
    ident = iceberg_ident(table)
    ensure_namespace(catalog, table)

    if not catalog.table_exists(ident):
        tbl = catalog.create_table(
            ident,
            schema=norm.schema,
            properties={**TABLE_PROPERTIES, **(properties or {})},
        )
        if norm.num_rows > 0:
            aligned = align_arrow_to_table(norm, tbl.schema().as_arrow())
            tbl.append(aligned)
        return

    tbl = catalog.load_table(ident)
    existing_arrow = tbl.schema().as_arrow()
    existing_sig = logical_arrow_signature(existing_arrow)
    new_sig = logical_arrow_signature(norm.schema)

    if existing_sig == new_sig:
        aligned = align_arrow_to_table(norm, existing_arrow)
        with tbl.transaction() as tx:
            if tbl.properties.get("read.parquet.vectorization.enabled") != "false":
                tx.set_properties({"read.parquet.vectorization.enabled": "false"})
            tx.overwrite(aligned)
        return

    existing_map = dict(existing_sig)
    new_map = dict(new_sig)
    removed = [name for name in existing_map if name not in new_map]
    retyped = [name for name in existing_map if name in new_map and existing_map[name] != new_map[name]]
    added = [name for name in new_map if name not in existing_map]

    with tbl.transaction() as tx:
        if tbl.properties.get("read.parquet.vectorization.enabled") != "false":
            tx.set_properties({"read.parquet.vectorization.enabled": "false"})
        if removed or retyped:
            with tx.update_schema(allow_incompatible_changes=True) as us:
                for col_name in removed + retyped:
                    us.delete_column(col_name)
        if added or retyped:
            with tx.update_schema(allow_incompatible_changes=True) as us:
                for col_name in retyped:
                    us.add_column(col_name, _arrow_type_to_iceberg(norm.schema.field(col_name).type))
                if added:
                    us.union_by_name(norm.select(added).schema)
        updated_schema = tx.table_metadata.schema().as_arrow()
        aligned = align_arrow_to_table(norm, updated_schema)
        tx.overwrite(aligned)


def append_rows_duckdb(catalog: Catalog, arrow_table: pa.Table, table: str) -> None:
    """Append ``arrow_table`` to ``table``, creating it on first write and adding new columns if needed."""
    norm = normalize_arrow_for_iceberg(arrow_table)
    ident = iceberg_ident(table)

    if not catalog.table_exists(ident):
        ensure_namespace(catalog, table)
        try:
            tbl = catalog.create_table(ident, schema=norm.schema, properties=TABLE_PROPERTIES)
            if norm.num_rows > 0:
                tbl.append(align_arrow_to_table(norm, tbl.schema().as_arrow()))
            return
        except TableAlreadyExistsError:
            logger.info("%s was created concurrently, appending", table)

    tbl = catalog.load_table(ident)
    existing_names = set(tbl.schema().column_names)
    if set(norm.column_names) - existing_names:
        with tbl.update_schema() as us:
            us.union_by_name(norm.schema)
        tbl = catalog.load_table(ident)
    aligned = align_arrow_to_table(norm, tbl.schema().as_arrow())
    with tbl.transaction() as tx:
        if tbl.properties.get("read.parquet.vectorization.enabled") != "false":
            tx.set_properties({"read.parquet.vectorization.enabled": "false"})
        tx.append(aligned)


def _table_properties(catalog: Catalog, table: str) -> dict[str, Any]:
    return dict(catalog.load_table(iceberg_ident(table)).properties)
