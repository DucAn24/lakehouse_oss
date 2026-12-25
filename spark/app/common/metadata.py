"""Table metadata: the YAML files under spark/app/metadata/ that drive the bronze and silver layers.

    metadata/
      bronze/<table>.yml      Kafka (Debezium) topic  -> lakehouse.bronze.<table>
                              or a JDBC table/query   -> lakehouse.bronze.<table>  (full | incremental | period)
      silver/<table>.yml      bronze table(s)         -> lakehouse.silver.<table>
      reference/<name>.yml    shared value maps used by silver columns (`map_ref`)
      connections.yml         JDBC connections referenced by `source: {jdbc: {connection: ...}}`

One file per table, file name = table name. The files are the single source of truth for: the
table registry (common.tables), the Kafka payload schemas (jobs/bronze/kafka_to_bronze.py), the
JDBC loads (jobs/bronze/jdbc_to_bronze.py, common.jdbc), the
silver transformations (common.engine), the bronze/silver data quality rules (common.quality),
the Airflow silver tasks (airflow/dags/silver_tasks.py) and the catalog-api lineage.

Pure Python + PyYAML (no Spark import), so Airflow, scripts and the catalog can load it too. Every
file is validated on load; all problems are reported together in one MetadataError.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

METADATA_DIR = Path(os.environ.get("LAKEHOUSE_METADATA_DIR") or Path(__file__).resolve().parents[1] / "metadata")

PROCESSING_ENGINES = ("spark", "duckdb")

# Named column transforms usable in `transform:` (implemented as ColumnTransform in common.transforms).
TRANSFORM_NAMES = frozenset(
    {
        "trim",
        "upper",
        "lower",
        "initcap",
        "collapse_whitespace",
        "null_if_blank",
        "digits_only",
        "sha256",
        "cdc_timestamp",
        "flexible_timestamp",
        "flexible_date",
    }
)

# Built-in OOP DataFrame transforms usable in silver `enrich:` via `transform: <name>`.
DF_TRANSFORM_NAMES = frozenset(
    {
        "cdc_dedup",
        "dedup",
        "merge",
        "filter",
        "drop_nulls",
        "fill_nulls",
        "rename",
        "drop_columns",
        "clip_range",
        "union",
        "aggregate",
    }
)

# Technical metadata columns appended by the pipeline (never declared in YAML; names are reserved).
BRONZE_METADATA_COLUMNS = (
    "_source_topic",  # Kafka topic the event was read from (JDBC sources: <connection>.<schema>.<table>)
    "_kafka_partition",  # NULL for JDBC sources
    "_kafka_offset",  # NULL for JDBC sources
    "_kafka_timestamp",  # Kafka record timestamp (JDBC sources: extraction time)
    "_ingested_at",  # when kafka_to_bronze / jdbc_to_bronze wrote the row
    "_batch_id",  # pipeline run (Airflow run_id) that wrote the row
)
SILVER_METADATA_COLUMNS = (
    "processed_at",  # last time the row content changed (kept on no-op reruns)
    "_source_table",  # bronze table the row comes from
    "_cdc_op",  # Debezium op of the latest source event (c | r | u)
    "_cdc_ts_ms",  # Debezium ts_ms of the latest source event
    "_record_hash",  # xxhash64 of the business columns
    "_batch_id",  # pipeline run that last changed the row
)

_TABLE_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_SPARK_TYPE = re.compile(r"^[a-z]+(\(\s*\d+\s*(,\s*\d+\s*)?\))?$")
_DOTTED = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)+$")

_BRONZE_FIELDS = {"table", "description", "enabled", "source", "load", "keys", "columns", "options", "quality"}
_JDBC_FIELDS = {"connection", "table", "query", "fetchsize"}
_LOAD_FIELDS = {"mode", "column", "initial_value", "period", "periods"}
_CONNECTION_FIELDS = {"url", "user", "password", "driver", "properties"}
_JDBC_TABLE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*(\.[A-Za-z_][A-Za-z0-9_$]*){0,2}$")

# JDBC (non-CDC) bronze load modes (see jobs/bronze/jdbc_to_bronze.py):
#   full         read the whole source table and replace the bronze table
#   incremental  read rows whose `column` (watermark) is above the max already in bronze, append them
#   period       read one time window [start, end) of `column` and replace that window in bronze
LOAD_MODES = ("full", "incremental", "period")
PERIOD_UNITS = ("hour", "day", "week", "month")
_PERIOD_COLUMN_TYPES = ("timestamp", "timestamp_ntz", "date", "string")
_WATERMARK_COLUMN_TYPES = ("timestamp", "timestamp_ntz", "date", "string", "int", "integer", "bigint", "long", "smallint")
_SILVER_FIELDS = {
    "table",
    "description",
    "domain",
    "enabled",
    "engine",
    "source",
    "keys",
    "columns",
    "filter",
    "enrich",
    "derived",
    "quality",
}
_COLUMN_FIELDS = {"from", "expr", "transform", "cast", "default", "map", "map_ref", "map_default", "description"}
_LOOKUP_FIELDS = {"source", "keys", "join_on", "columns", "broadcast"}
_CUSTOM_FIELDS = {"custom_transform", "params", "sources"}
_DF_TRANSFORM_FIELDS = {"transform", "params", "sources"}


class MetadataError(ValueError):
    """One or more metadata files are invalid."""


# ---------------------------------------------------------------------------
# Model
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ColumnSpec:
    """One output column. Built as: expr | col(from) -> transforms -> cast -> map -> default."""

    name: str
    source: str | None = None  # `from`: input column (default: the column name)
    expr: str | None = None  # Spark SQL expression, instead of `from`
    transforms: tuple[str, ...] = ()
    cast: str | None = None
    map_values: dict[str, Any] | None = None  # resolved `map` / `map_ref`
    map_default: Any = None
    default: Any = None
    has_default: bool = False
    description: str = ""

    @property
    def input_column(self) -> str | None:
        """The input column read by this spec (None for a SQL expression)."""
        return None if self.expr is not None else (self.source or self.name)


@dataclass(frozen=True)
class Lookup:
    """Left join of a CDC-deduplicated bronze table (e.g. a code -> label translation)."""

    source: str  # bronze table
    keys: tuple[str, ...]  # its business key (CDC dedup)
    columns: tuple[ColumnSpec, ...]  # columns read from it, including the join columns
    join_on: dict[str, str]  # silver column -> lookup column; lookup join columns are dropped
    broadcast: bool = False


@dataclass(frozen=True)
class CustomTransform:
    """Python hook (`DataFrameTransform` subclass or `fn(spark, df, **params) -> DataFrame`)."""

    function: str  # dotted path, e.g. common.enrichments.GeolocationEnrichment
    params: dict[str, Any] = field(default_factory=dict)
    sources: tuple[str, ...] = ()  # bronze tables the hook reads (lineage)


@dataclass(frozen=True)
class TransformStep:
    """Built-in OOP DataFrameTransform step (e.g. dedup, merge, fill_nulls, clip_range)."""

    name: str
    params: dict[str, Any] = field(default_factory=dict)
    sources: tuple[str, ...] = ()  # bronze tables read by the step (lineage)


@dataclass(frozen=True)
class JdbcSource:
    """A table or SELECT query read over JDBC (connection defined in metadata/connections.yml)."""

    connection: str
    table: str | None = None  # e.g. public.olist_orders
    query: str | None = None  # instead of `table`: any SELECT, wrapped as a subquery
    fetchsize: int = 10000


@dataclass(frozen=True)
class LoadSpec:
    """How a JDBC bronze table is loaded: full | incremental | period."""

    mode: str = "full"
    column: str | None = None  # incremental: watermark column; period: date/timestamp column
    initial_value: str | int | float | None = None  # incremental: lower bound of the very first load
    period: str = "day"  # period: hour | day | week | month
    periods: int = 1  # period: number of periods loaded by a run (default window = the previous one)


@dataclass(frozen=True)
class BronzeTable:
    name: str
    topic: str  # Kafka topic, or `<connection>.<schema>.<table>` source id for a JDBC table
    keys: tuple[str, ...]  # business key inside the `after` image (may be empty)
    columns: dict[str, str]  # payload column -> Spark SQL type
    description: str = ""
    repartition: int = 10
    quality_rules: dict[str, str] = field(default_factory=dict)  # extra rules: name -> SQL
    enabled: bool = True
    path: Path | None = None
    jdbc: JdbcSource | None = None  # set for JDBC (non-CDC) sources
    load: LoadSpec = field(default_factory=LoadSpec)

    @property
    def source_type(self) -> str:
        """`kafka` (Debezium CDC topic) or `jdbc` (direct database read)."""
        return "jdbc" if self.jdbc is not None else "kafka"

    @property
    def source_database(self) -> str:
        return self.topic.split(".", 1)[0]


@dataclass(frozen=True)
class SilverTable:
    name: str
    source: str  # main bronze table, CDC-deduplicated on cdc_keys
    keys: tuple[str, ...]  # MERGE key + DQ primary key
    cdc_keys: tuple[str, ...]  # payload columns behind `keys`
    columns: tuple[ColumnSpec, ...]
    filters: tuple[str, ...] = ()
    enrich: tuple[Lookup | CustomTransform | TransformStep, ...] = ()
    derived: tuple[ColumnSpec, ...] = ()
    quality_rules: dict[str, str] = field(default_factory=dict)
    domain: str = ""
    description: str = ""
    enabled: bool = True
    engine: str | None = None
    path: Path | None = None

    @property
    def bronze_sources(self) -> tuple[str, ...]:
        """Every bronze table this silver table reads, main source first."""
        names = [self.source]
        for step in self.enrich:
            names.extend([step.source] if isinstance(step, Lookup) else step.sources)
        return tuple(dict.fromkeys(names))


# ---------------------------------------------------------------------------
# Loading + validation
# ---------------------------------------------------------------------------
class _Problems:
    def __init__(self) -> None:
        self.items: list[str] = []

    def add(self, where: str, message: str) -> None:
        self.items.append(f"{where}: {message}")

    def raise_if_any(self) -> None:
        if self.items:
            raise MetadataError("Invalid table metadata:\n" + "\n".join(f"  - {p}" for p in self.items))


def _read(path: Path, problems: _Problems) -> dict | None:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        problems.add(path.name, f"invalid YAML ({exc})")
        return None
    if not isinstance(data, dict):
        problems.add(path.name, "must be a mapping")
        return None
    return data


def _str_list(value: Any) -> list[str] | None:
    if isinstance(value, str):
        return [value]
    if isinstance(value, list) and all(isinstance(v, str) for v in value):
        return list(value)
    return None


def _rules(data: dict, where: str, problems: _Problems) -> dict[str, str]:
    quality = data.get("quality") or {}
    if not isinstance(quality, dict) or set(quality) - {"rules"}:
        problems.add(where, "quality must be a mapping with a single `rules` key")
        return {}
    rules = quality.get("rules") or {}
    if not isinstance(rules, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in rules.items()):
        problems.add(where, "quality.rules must map a rule name to a SQL boolean expression")
        return {}
    return dict(rules)


def _check_common(data: dict, path: Path, allowed: set[str], problems: _Problems) -> str:
    where = f"{path.parent.name}/{path.name}"
    unknown = set(data) - allowed
    if unknown:
        problems.add(where, f"unknown fields {sorted(unknown)} (allowed: {sorted(allowed)})")
    name = data.get("table")
    if name != path.stem:
        problems.add(where, f"`table` must equal the file name ({path.stem!r}), got {name!r}")
    if not isinstance(data.get("enabled", True), bool):
        problems.add(where, "`enabled` must be true or false")
    return where


def _load_connections(path: Path, problems: _Problems) -> dict[str, dict[str, Any]]:
    """metadata/connections.yml: `connections: {<name>: {url, user, password, driver, properties}}`.

    Values may contain ${ENV_VAR} placeholders; they are resolved at run time (common.jdbc), never here.
    """
    if not path.is_file():
        return {}
    data = _read(path, problems)
    if data is None:
        return {}
    connections = data.get("connections")
    if set(data) - {"connections", "description"} or not isinstance(connections, dict):
        problems.add(path.name, "must contain a `connections` mapping of name -> {url, user, password, driver}")
        return {}
    result: dict[str, dict[str, Any]] = {}
    for name, spec in connections.items():
        where = f"{path.name} connection {name}"
        if not isinstance(name, str) or not _TABLE_NAME.match(name):
            problems.add(where, "connection names must be lower_snake_case")
            continue
        if not isinstance(spec, dict) or not isinstance(spec.get("url"), str) or not spec["url"].startswith("jdbc:"):
            problems.add(where, "must be a mapping with a `url: jdbc:...`")
            continue
        unknown = set(spec) - _CONNECTION_FIELDS
        if unknown:
            problems.add(where, f"unknown fields {sorted(unknown)} (allowed: {sorted(_CONNECTION_FIELDS)})")
        if not isinstance(spec.get("properties", {}), dict):
            problems.add(where, "properties must be a mapping of JDBC options")
        result[name] = dict(spec)
    return result


def _scalar(value: Any) -> str | int | float | None:
    """YAML parses unquoted dates/timestamps into date objects: keep them as ISO strings."""
    if value is None or isinstance(value, (int, float, str)) and not isinstance(value, bool):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat(sep=" ") if hasattr(value, "hour") else value.isoformat()
    return str(value)


def _jdbc_source(
    raw: Any, name: str, where: str, connections: dict[str, dict], problems: _Problems
) -> tuple[JdbcSource | None, str]:
    """Validate `source: {jdbc: {...}}`; returns the spec and its lineage id `<connection>.<schema>.<table>`."""
    if not isinstance(raw, dict):
        problems.add(where, "source.jdbc must be a mapping {connection, table | query, fetchsize}")
        return None, ""
    unknown = set(raw) - _JDBC_FIELDS
    if unknown:
        problems.add(where, f"source.jdbc: unknown fields {sorted(unknown)} (allowed: {sorted(_JDBC_FIELDS)})")
    connection = raw.get("connection")
    if connection not in connections:
        problems.add(where, f"source.jdbc: connection {connection!r} is not defined in metadata/connections.yml")
    table, query = raw.get("table"), raw.get("query")
    if (table is None) == (query is None):
        problems.add(where, "source.jdbc: set exactly one of `table` or `query`")
    if table is not None and (not isinstance(table, str) or not _JDBC_TABLE.match(table)):
        problems.add(where, f"source.jdbc: table must be [catalog.][schema.]table, got {table!r}")
    if query is not None and (
        not isinstance(query, str) or not re.match(r"^\s*(select|with)\b", query, re.IGNORECASE) or ";" in query
    ):
        problems.add(where, "source.jdbc: query must be a single SELECT (or WITH ... SELECT) without `;`")
    fetchsize = raw.get("fetchsize", 10000)
    if not isinstance(fetchsize, int) or isinstance(fetchsize, bool) or fetchsize < 1:
        problems.add(where, "source.jdbc: fetchsize must be a positive int")
        fetchsize = 10000
    source_id = f"{connection}.{table}" if isinstance(table, str) else f"{connection}.query.{name}"
    return JdbcSource(
        connection=str(connection),
        table=table if isinstance(table, str) else None,
        query=query if isinstance(query, str) else None,
        fetchsize=fetchsize,
    ), source_id


def _load_spec(raw: Any, where: str, columns: dict, problems: _Problems) -> LoadSpec:
    if raw is None:
        return LoadSpec()
    if not isinstance(raw, dict):
        problems.add(where, "load must be a mapping {mode, column, initial_value, period, periods}")
        return LoadSpec()
    unknown = set(raw) - _LOAD_FIELDS
    if unknown:
        problems.add(where, f"load: unknown fields {sorted(unknown)} (allowed: {sorted(_LOAD_FIELDS)})")
    mode = raw.get("mode", "full")
    if mode not in LOAD_MODES:
        problems.add(where, f"load.mode must be one of {list(LOAD_MODES)}, got {mode!r}")
        mode = "full"
    column = raw.get("column")
    if mode != "full":
        allowed_types = _WATERMARK_COLUMN_TYPES if mode == "incremental" else _PERIOD_COLUMN_TYPES
        if not isinstance(column, str) or column not in columns:
            problems.add(where, f"load.column is required for mode {mode} and must be a declared column")
        elif str(columns[column]).split("(")[0] not in allowed_types:
            problems.add(where, f"load.column {column} ({columns[column]}) must be one of {list(allowed_types)} for mode {mode}")
    period = raw.get("period", "day")
    if period not in PERIOD_UNITS:
        problems.add(where, f"load.period must be one of {list(PERIOD_UNITS)}, got {period!r}")
        period = "day"
    periods = raw.get("periods", 1)
    if not isinstance(periods, int) or isinstance(periods, bool) or periods < 1:
        problems.add(where, "load.periods must be a positive int")
        periods = 1
    return LoadSpec(
        mode=mode,
        column=column if isinstance(column, str) else None,
        initial_value=_scalar(raw.get("initial_value")),
        period=period,
        periods=periods,
    )


def _load_bronze(directory: Path, connections: dict[str, dict], problems: _Problems) -> dict[str, BronzeTable]:
    tables: dict[str, BronzeTable] = {}
    for path in sorted(directory.glob("*.yml")):
        data = _read(path, problems)
        if data is None:
            continue
        where = _check_common(data, path, _BRONZE_FIELDS, problems)
        if not _TABLE_NAME.match(path.stem):
            problems.add(where, "table names must be lower_snake_case")

        source = data.get("source")
        jdbc: JdbcSource | None = None
        if isinstance(source, dict) and set(source) == {"jdbc"}:
            jdbc, topic = _jdbc_source(source["jdbc"], path.stem, where, connections, problems)
        else:
            topic = source.get("topic") if isinstance(source, dict) else None
            if not isinstance(source, dict) or set(source) - {"topic"} or not isinstance(topic, str) or topic.count(".") < 1:
                problems.add(
                    where,
                    "source must be {topic: <server>.<schema>.<table>} (Kafka CDC) or {jdbc: {connection, table | query}}",
                )
                topic = ""
        if jdbc is None and "load" in data:
            problems.add(where, "`load` is only supported for JDBC sources (source: {jdbc: ...})")

        columns = data.get("columns")
        if not isinstance(columns, dict) or not columns:
            problems.add(where, "columns must map each payload column to a Spark type")
            columns = {}
        for column, dtype in columns.items():
            if not isinstance(dtype, str) or not _SPARK_TYPE.match(dtype):
                problems.add(where, f"column {column}: invalid Spark type {dtype!r}")
            if str(column).startswith("_"):
                problems.add(where, f"column {column}: names starting with `_` are reserved for metadata columns")

        keys = _str_list(data.get("keys", []))
        if keys is None:
            problems.add(where, "keys must be a list of payload columns")
            keys = []
        for key in keys:
            if key not in columns:
                problems.add(where, f"key {key} is not a declared column")

        options = data.get("options") or {}
        repartition = options.get("repartition", 10) if isinstance(options, dict) else None
        if not isinstance(options, dict) or set(options) - {"repartition"} or not isinstance(repartition, int) or repartition < 1:
            problems.add(where, "options supports only `repartition: <positive int>`")
            repartition = 10

        load = _load_spec(data.get("load"), where, columns, problems) if jdbc is not None else LoadSpec()

        tables[path.stem] = BronzeTable(
            name=path.stem,
            topic=topic,
            keys=tuple(keys),
            columns={str(k): str(v) for k, v in columns.items()},
            description=str(data.get("description", "")).strip(),
            repartition=repartition,
            quality_rules=_rules(data, where, problems),
            enabled=data.get("enabled", True) is not False,
            path=path,
            jdbc=jdbc,
            load=load,
        )
    return tables


def _load_reference(directory: Path, name: str, where: str, problems: _Problems) -> tuple[dict, Any] | None:
    path = directory / f"{name}.yml"
    if not path.is_file():
        problems.add(where, f"map_ref {name!r}: reference/{name}.yml not found")
        return None
    data = _read(path, problems)
    if data is None:
        return None
    if set(data) - {"description", "values", "default"} or not isinstance(data.get("values"), dict):
        problems.add(f"reference/{path.name}", "must contain `values` (mapping) and optionally `default`, `description`")
        return None
    return dict(data["values"]), data.get("default")


def _column(
    name: Any,
    spec: Any,
    where: str,
    reference_dir: Path,
    problems: _Problems,
) -> ColumnSpec | None:
    if not isinstance(name, str) or not name:
        problems.add(where, f"invalid column name {name!r}")
        return None
    if name.startswith("_") or name in SILVER_METADATA_COLUMNS:
        problems.add(where, f"column {name}: name is reserved for metadata columns")
    if spec is None:
        spec = {}
    if isinstance(spec, str):
        return ColumnSpec(name=name, expr=spec)
    if not isinstance(spec, dict):
        problems.add(where, f"column {name}: must be a SQL expression string or a mapping")
        return None
    unknown = set(spec) - _COLUMN_FIELDS
    if unknown:
        problems.add(where, f"column {name}: unknown fields {sorted(unknown)} (allowed: {sorted(_COLUMN_FIELDS)})")
    if "from" in spec and "expr" in spec:
        problems.add(where, f"column {name}: use either `from` or `expr`, not both")
    for text_field in ("from", "expr", "cast"):
        if text_field in spec and not isinstance(spec[text_field], str):
            problems.add(where, f"column {name}: `{text_field}` must be a string")
    if isinstance(spec.get("cast"), str) and not _SPARK_TYPE.match(spec["cast"]):
        problems.add(where, f"column {name}: invalid cast type {spec['cast']!r}")

    transforms = _str_list(spec.get("transform", []))
    if transforms is None:
        problems.add(where, f"column {name}: transform must be a name or a list of names")
        transforms = []
    for transform in transforms:
        if transform not in TRANSFORM_NAMES:
            problems.add(where, f"column {name}: unknown transform {transform!r} (known: {sorted(TRANSFORM_NAMES)})")

    map_values, map_default = None, spec.get("map_default")
    if "map" in spec and "map_ref" in spec:
        problems.add(where, f"column {name}: use either `map` or `map_ref`, not both")
    elif "map" in spec:
        if not isinstance(spec["map"], dict):
            problems.add(where, f"column {name}: map must be a mapping")
        else:
            map_values = dict(spec["map"])
    elif "map_ref" in spec:
        ref = _load_reference(reference_dir, str(spec["map_ref"]), f"{where} column {name}", problems)
        if ref is not None:
            map_values, ref_default = ref
            map_default = spec.get("map_default", ref_default)
    elif "map_default" in spec:
        problems.add(where, f"column {name}: map_default needs `map` or `map_ref`")

    return ColumnSpec(
        name=name,
        source=spec.get("from"),
        expr=spec.get("expr"),
        transforms=tuple(transforms),
        cast=spec.get("cast"),
        map_values=map_values,
        map_default=map_default,
        default=spec.get("default"),
        has_default="default" in spec,
        description=str(spec.get("description", "")),
    )


def _columns(raw: Any, where: str, reference_dir: Path, problems: _Problems, required: bool = True) -> list[ColumnSpec]:
    if raw is None and not required:
        return []
    if not isinstance(raw, dict) or (required and not raw):
        problems.add(where, "must be a non-empty mapping of column name -> spec")
        return []
    specs = [_column(name, spec, where, reference_dir, problems) for name, spec in raw.items()]
    return [s for s in specs if s is not None]


def _enrich_step(
    raw: Any,
    where: str,
    bronze: dict[str, BronzeTable],
    silver_columns: set[str],
    reference_dir: Path,
    problems: _Problems,
) -> Lookup | CustomTransform | TransformStep | None:
    if isinstance(raw, dict) and set(raw) == {"lookup"}:
        spec = raw["lookup"]
        here = f"{where} lookup"
        if not isinstance(spec, dict):
            problems.add(here, "must be a mapping")
            return None
        unknown = set(spec) - _LOOKUP_FIELDS
        if unknown:
            problems.add(here, f"unknown fields {sorted(unknown)} (allowed: {sorted(_LOOKUP_FIELDS)})")
        source = spec.get("source")
        if source not in bronze:
            problems.add(here, f"source {source!r} is not an enabled bronze table")
        keys = _str_list(spec.get("keys", [])) or []
        if source in bronze:
            for key in keys:
                if key not in bronze[source].columns:
                    problems.add(here, f"key {key} is not a column of bronze {source}")
        columns = _columns(spec.get("columns"), f"{here} columns", reference_dir, problems)
        on = spec.get("join_on")
        lookup_names = {c.name for c in columns}
        if not isinstance(on, dict) or not on:
            problems.add(here, "join_on must map silver columns to lookup columns")
            on = {}
        for left, right in on.items():
            if left not in silver_columns:
                problems.add(here, f"join_on: {left} is not a silver column declared before this step")
            if right not in lookup_names:
                problems.add(here, f"join_on: {right} is not one of the lookup columns")
        clashes = (lookup_names - set(on.values())) & silver_columns
        if clashes:
            problems.add(here, f"lookup columns {sorted(clashes)} already exist in the silver table")
        if not isinstance(spec.get("broadcast", False), bool):
            problems.add(here, "broadcast must be true or false")
        return Lookup(
            source=str(source),
            keys=tuple(keys),
            columns=tuple(columns),
            join_on={str(k): str(v) for k, v in on.items()},
            broadcast=bool(spec.get("broadcast", False)),
        )

    if isinstance(raw, dict) and "custom_transform" in raw:
        here = f"{where} custom_transform"
        unknown = set(raw) - _CUSTOM_FIELDS
        if unknown:
            problems.add(here, f"unknown fields {sorted(unknown)} (allowed: {sorted(_CUSTOM_FIELDS)})")
        function = raw["custom_transform"]
        if not isinstance(function, str) or not _DOTTED.match(function):
            problems.add(here, f"must be a dotted path module.function, got {function!r}")
        params = raw.get("params") or {}
        if not isinstance(params, dict):
            problems.add(here, "params must be a mapping")
            params = {}
        sources = _str_list(raw.get("sources", [])) or []
        for source in sources:
            if source not in bronze:
                problems.add(here, f"source {source!r} is not an enabled bronze table")
        return CustomTransform(function=str(function), params=dict(params), sources=tuple(sources))

    if isinstance(raw, dict) and "transform" in raw:
        here = f"{where} transform"
        unknown = set(raw) - _DF_TRANSFORM_FIELDS
        if unknown:
            problems.add(here, f"unknown fields {sorted(unknown)} (allowed: {sorted(_DF_TRANSFORM_FIELDS)})")
        name = raw["transform"]
        if not isinstance(name, str) or name not in DF_TRANSFORM_NAMES:
            problems.add(here, f"unknown DataFrame transform {name!r} (known: {sorted(DF_TRANSFORM_NAMES)})")
        params = raw.get("params") or {}
        if not isinstance(params, dict):
            problems.add(here, "params must be a mapping")
            params = {}
        sources = _str_list(raw.get("sources", [])) or []
        for source in sources:
            if source not in bronze:
                problems.add(here, f"source {source!r} is not an enabled bronze table")
        return TransformStep(name=str(name), params=dict(params), sources=tuple(sources))

    problems.add(
        where,
        "each enrich step must be {lookup: {...}}, {transform: <name>, ...}, or {custom_transform: module.ClassOrFn, ...}",
    )
    return None


def _load_silver(directory: Path, reference_dir: Path, bronze: dict[str, BronzeTable], problems: _Problems) -> dict[str, SilverTable]:
    tables: dict[str, SilverTable] = {}
    for path in sorted(directory.glob("*.yml")):
        data = _read(path, problems)
        if data is None:
            continue
        where = _check_common(data, path, _SILVER_FIELDS, problems)
        enabled = data.get("enabled", True) is not False

        raw_engine = data.get("engine")
        if raw_engine is not None and (not isinstance(raw_engine, str) or raw_engine not in PROCESSING_ENGINES):
            problems.add(where, f"engine must be one of {list(PROCESSING_ENGINES)}, got {raw_engine!r}")
        engine = raw_engine if isinstance(raw_engine, str) and raw_engine in PROCESSING_ENGINES else None

        source = data.get("source")
        if not isinstance(source, str) or source not in bronze:
            problems.add(where, f"source {source!r} is not an enabled bronze table")
        payload = bronze[source].columns if isinstance(source, str) and source in bronze else {}

        columns = _columns(data.get("columns"), f"{where} columns", reference_dir, problems)
        by_name = {c.name: c for c in columns}
        for spec in columns:
            if spec.input_column is not None and payload and spec.input_column not in payload:
                problems.add(where, f"column {spec.name}: input column {spec.input_column} is not in bronze {source}")

        keys = _str_list(data.get("keys"))
        if not keys:
            problems.add(where, "keys must list the business key columns (MERGE key)")
            keys = []
        cdc_keys = []
        for key in keys:
            spec = by_name.get(key)
            if spec is None:
                problems.add(where, f"key {key} must be one of the `columns`")
            elif spec.input_column is None:
                problems.add(where, f"key {key} is a SQL expression: it must be read from a payload column (`from`)")
            else:
                cdc_keys.append(spec.input_column)

        filters = _str_list(data.get("filter", []))
        if filters is None:
            problems.add(where, "filter must be a SQL condition or a list of conditions")
            filters = []

        known = set(by_name)
        enrich_raw = data.get("enrich") or []
        if not isinstance(enrich_raw, list):
            problems.add(where, "enrich must be a list of steps")
            enrich_raw = []
        enrich = []
        for i, raw in enumerate(enrich_raw):
            step = _enrich_step(raw, f"{where} enrich[{i}]", bronze, known, reference_dir, problems)
            if isinstance(step, Lookup):
                known |= {c.name for c in step.columns} - set(step.join_on.values())
            if step is not None:
                enrich.append(step)

        derived = _columns(data.get("derived"), f"{where} derived", reference_dir, problems, required=False)

        tables[path.stem] = SilverTable(
            name=path.stem,
            source=str(source),
            keys=tuple(keys),
            cdc_keys=tuple(cdc_keys),
            columns=tuple(columns),
            filters=tuple(filters),
            enrich=tuple(enrich),
            derived=tuple(derived),
            quality_rules=_rules(data, where, problems),
            domain=str(data.get("domain", "")),
            description=str(data.get("description", "")).strip(),
            enabled=enabled,
            engine=engine,
            path=path,
        )
    return tables


@lru_cache(maxsize=None)
def load_metadata(directory: Path = METADATA_DIR) -> tuple[dict[str, BronzeTable], dict[str, SilverTable]]:
    """Every *enabled* bronze and silver table, keyed and sorted by name (raises MetadataError)."""
    problems = _Problems()
    if not (directory / "bronze").is_dir() or not (directory / "silver").is_dir():
        raise MetadataError(f"metadata directory {directory} must contain bronze/ and silver/")
    connections = _load_connections(directory / "connections.yml", problems)
    bronze_all = _load_bronze(directory / "bronze", connections, problems)
    bronze = {name: t for name, t in bronze_all.items() if t.enabled}
    silver_all = _load_silver(directory / "silver", directory / "reference", bronze, problems)
    silver = {name: t for name, t in silver_all.items() if t.enabled}
    problems.raise_if_any()
    return bronze, silver


def bronze_tables(directory: Path = METADATA_DIR) -> dict[str, BronzeTable]:
    return load_metadata(directory)[0]


def silver_tables(directory: Path = METADATA_DIR) -> dict[str, SilverTable]:
    return load_metadata(directory)[1]


def bronze_by_topic(directory: Path = METADATA_DIR) -> dict[str, BronzeTable]:
    return {t.topic: t for t in bronze_tables(directory).values()}


def kafka_bronze_tables(directory: Path = METADATA_DIR) -> dict[str, BronzeTable]:
    """Enabled bronze tables fed by a Debezium Kafka topic (jobs/bronze/kafka_to_bronze.py)."""
    return {n: t for n, t in bronze_tables(directory).items() if t.source_type == "kafka"}


def jdbc_bronze_tables(directory: Path = METADATA_DIR) -> dict[str, BronzeTable]:
    """Enabled bronze tables read directly over JDBC (jobs/bronze/jdbc_to_bronze.py)."""
    return {n: t for n, t in bronze_tables(directory).items() if t.source_type == "jdbc"}


def jdbc_connections(directory: Path = METADATA_DIR) -> dict[str, dict[str, Any]]:
    """Raw (unresolved ${VAR}) connection specs from metadata/connections.yml."""
    problems = _Problems()
    connections = _load_connections(directory / "connections.yml", problems)
    problems.raise_if_any()
    return connections
