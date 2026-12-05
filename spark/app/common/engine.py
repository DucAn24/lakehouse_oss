"""Metadata-driven execution engine for Bronze and Silver tables.

Reads table definitions from ``common.metadata`` (YAML under ``spark/app/metadata/``) and executes:
  - Bronze: builds Debezium CDC schemas and enriches Kafka batches with standard technical metadata;
    rows read directly over JDBC (common.jdbc) are wrapped in the same Debezium layout.
  - Silver: composes an OOP ``TransformPipeline`` (CDC dedup -> column projection -> row filters ->
    enrichments [lookup / built-in DataFrameTransform / custom_transform] -> derived columns ->
    standard silver metadata columns) and MERGEs the result into Iceberg.
"""

from __future__ import annotations

import importlib
import os
from functools import reduce
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    broadcast,
    coalesce,
    col,
    current_timestamp,
    expr,
    from_json,
    lit,
    struct,
    when,
    xxhash64,
)
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType, _parse_datatype_string

from common.config import get_logger
from common.metadata import (
    METADATA_DIR,
    BronzeTable,
    ColumnSpec,
    CustomTransform,
    Lookup,
    SilverTable,
    TransformStep,
    silver_tables,
)
from common.tables import table_id
from common.transforms import (
    COLUMN_TRANSFORMS,
    CdcDedupTransform,
    DataFrameTransform,
    FilterTransform,
    TransformPipeline,
    build_df_transform,
)
from common.writers import upsert_with_metrics

logger = get_logger("common.engine")


def resolve_batch_id(batch_id: str | None = None) -> str:
    """Resolve the current pipeline batch identifier from CLI arg or Airflow/env context."""
    return batch_id or os.environ.get("PIPELINE_BATCH_ID") or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or "manual"


# ---------------------------------------------------------------------------
# Bronze helpers
# ---------------------------------------------------------------------------
def build_bronze_payload_schema(spec: BronzeTable) -> StructType:
    """Build a Spark StructType for a bronze table's Debezium before/after payload."""
    return StructType([StructField(name, _parse_datatype_string(dtype)) for name, dtype in spec.columns.items()])


def parse_bronze_kafka_df(df_kafka: DataFrame, spec: BronzeTable, batch_id: str | None = None) -> DataFrame:
    """Parse a raw Kafka DataFrame using the bronze table's metadata and attach bronze metadata columns."""
    payload_schema = build_bronze_payload_schema(spec)
    envelope_schema = StructType(
        [
            StructField(
                "payload",
                StructType(
                    [
                        StructField("before", payload_schema),
                        StructField("after", payload_schema),
                        StructField("op", StringType()),
                        StructField("ts_ms", LongType()),
                    ]
                ),
            )
        ]
    )
    resolved_batch = resolve_batch_id(batch_id)

    return (
        df_kafka.select(
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp"),
            from_json(col("value").cast("string"), envelope_schema).alias("data"),
        )
        .select(
            col("data.payload.before").alias("before"),
            col("data.payload.after").alias("after"),
            col("data.payload.op").alias("op"),
            col("data.payload.ts_ms").alias("ts_ms"),
            col("topic").alias("_source_topic"),
            col("partition").alias("_kafka_partition"),
            col("offset").alias("_kafka_offset"),
            col("timestamp").alias("_kafka_timestamp"),
            current_timestamp().alias("_ingested_at"),
            lit(resolved_batch).cast("string").alias("_batch_id"),
        )
    )


def build_bronze_jdbc_df(df_source: DataFrame, spec: BronzeTable, ts_ms: int, batch_id: str | None = None) -> DataFrame:
    """Wrap rows read over JDBC in the Debezium bronze layout (same schema as ``parse_bronze_kafka_df``).

    Every row becomes a snapshot read: ``before`` = NULL, ``after`` = the declared columns cast to their
    YAML types, ``op`` = 'r', ``ts_ms`` = extraction time. ``_source_topic`` holds the JDBC source id
    (``<connection>.<schema>.<table>``); the Kafka partition/offset columns are NULL and
    ``_kafka_timestamp`` is the extraction time.
    """
    payload_schema = build_bronze_payload_schema(spec)
    after = struct(*[col(f"`{f.name}`").cast(f.dataType).alias(f.name) for f in payload_schema.fields])
    extracted = (lit(ts_ms) / 1000).cast(TimestampType())
    return df_source.select(
        lit(None).cast(payload_schema).alias("before"),
        after.alias("after"),
        lit("r").alias("op"),
        lit(ts_ms).cast(LongType()).alias("ts_ms"),
        lit(spec.topic).alias("_source_topic"),
        lit(None).cast(IntegerType()).alias("_kafka_partition"),
        lit(None).cast(LongType()).alias("_kafka_offset"),
        extracted.alias("_kafka_timestamp"),
        current_timestamp().alias("_ingested_at"),
        lit(resolve_batch_id(batch_id)).cast("string").alias("_batch_id"),
    )


# ---------------------------------------------------------------------------
# Silver OOP pipeline stages
# ---------------------------------------------------------------------------
def _eval_column(spec: ColumnSpec) -> Column:
    c: Column = expr(spec.expr) if spec.expr is not None else col(spec.input_column)

    for transform_name in spec.transforms:
        c = COLUMN_TRANSFORMS[transform_name].apply(c)

    if spec.cast is not None:
        c = c.cast(spec.cast)

    if spec.map_values is not None:
        mapped: Column | None = None
        for k, v in spec.map_values.items():
            mapped = when(c == lit(k), lit(v)) if mapped is None else mapped.when(c == lit(k), lit(v))
        c = mapped.otherwise(lit(spec.map_default)) if mapped is not None else lit(spec.map_default)

    if spec.has_default:
        c = coalesce(c, lit(spec.default))

    return c.alias(spec.name)


class _ProjectColumnsTransform(DataFrameTransform):
    name = "project_columns"

    def __init__(self, columns: tuple[ColumnSpec, ...]) -> None:
        self.columns = columns

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        return df.select(*[_eval_column(c) for c in self.columns], col("_cdc_op"), col("_cdc_ts_ms"))


class _LookupTransform(DataFrameTransform):
    name = "lookup"

    def __init__(self, step: Lookup) -> None:
        self.step = step

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        raw = spark.table(table_id("bronze", self.step.source))
        if self.step.keys:
            deduped = CdcDedupTransform(key_cols=list(self.step.keys)).apply(spark, raw)
        else:
            deduped = raw.filter(col("op") != "d").select("after.*")

        lookup_df = deduped.select(*[_eval_column(c) for c in self.step.columns])
        non_null_cond = reduce(lambda a, b: a & b, [col(right).isNotNull() for right in self.step.join_on.values()])
        lookup_df = lookup_df.filter(non_null_cond)

        right_df = broadcast(lookup_df) if self.step.broadcast else lookup_df
        join_cond = reduce(lambda a, b: a & b, [df[left] == right_df[right] for left, right in self.step.join_on.items()])
        joined = df.join(right_df, join_cond, "left")
        for right in self.step.join_on.values():
            joined = joined.drop(right_df[right])
        return joined


class _CustomTransformAdapter(DataFrameTransform):
    """Adapts a ``DataFrameTransform`` subclass or ``fn(spark, df, **params)`` hook."""

    name = "custom_transform"

    def __init__(self, step: CustomTransform) -> None:
        self.step = step

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        module_name, attr_name = self.step.function.rsplit(".", 1)
        target = getattr(importlib.import_module(module_name), attr_name)
        if isinstance(target, type) and issubclass(target, DataFrameTransform):
            return target(**self.step.params).apply(spark, df)
        return target(spark, df, **self.step.params)


class _DerivedColumnsTransform(DataFrameTransform):
    name = "derived_columns"

    def __init__(self, derived: tuple[ColumnSpec, ...]) -> None:
        self.derived = derived

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        result = df
        for col_spec in self.derived:
            result = result.withColumn(col_spec.name, _eval_column(col_spec))
        return result


class _SilverMetadataTransform(DataFrameTransform):
    name = "silver_metadata"

    def __init__(self, source_table: str, batch_id: str | None = None) -> None:
        self.source_table = source_table
        self.batch_id = batch_id

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        business_cols = [c for c in df.columns if c not in ("_cdc_op", "_cdc_ts_ms")]
        record_hash = xxhash64(*[col(f"`{c}`") for c in business_cols])
        resolved_batch = resolve_batch_id(self.batch_id)

        return df.select(
            *[col(f"`{c}`") for c in business_cols],
            current_timestamp().alias("processed_at"),
            lit(self.source_table).alias("_source_table"),
            col("_cdc_op"),
            col("_cdc_ts_ms"),
            record_hash.alias("_record_hash"),
            lit(resolved_batch).cast("string").alias("_batch_id"),
        )


def build_silver_pipeline(spec: SilverTable, batch_id: str | None = None) -> TransformPipeline:
    """Compose the full OOP TransformPipeline for a SilverTable metadata spec."""
    pipeline = TransformPipeline()
    pipeline.add(CdcDedupTransform(key_cols=list(spec.cdc_keys), keep_cdc_meta=True))
    pipeline.add(_ProjectColumnsTransform(spec.columns))

    if spec.filters:
        pipeline.add(FilterTransform(list(spec.filters)))

    for step in spec.enrich:
        if isinstance(step, Lookup):
            pipeline.add(_LookupTransform(step))
        elif isinstance(step, TransformStep):
            pipeline.add(build_df_transform(step.name, **step.params))
        else:
            pipeline.add(_CustomTransformAdapter(step))

    if spec.derived:
        pipeline.add(_DerivedColumnsTransform(spec.derived))

    pipeline.add(_SilverMetadataTransform(spec.source, batch_id=batch_id))
    return pipeline


def build_silver_df(spark: SparkSession, spec: SilverTable, batch_id: str | None = None) -> DataFrame:
    """Build the full silver DataFrame (business + standard metadata columns) from its YAML spec."""
    df_bronze = spark.table(table_id("bronze", spec.source))
    return build_silver_pipeline(spec, batch_id=batch_id).apply(spark, df_bronze)


def run_silver(
    spark: SparkSession,
    table_name: str,
    batch_id: str | None = None,
    metadata_dir: Path = METADATA_DIR,
) -> int:
    """Execute one metadata-driven silver table and MERGE it into Iceberg."""
    specs = silver_tables(metadata_dir)
    if table_name not in specs:
        raise KeyError(f"Unknown silver table: {table_name}")
    spec = specs[table_name]
    df_silver = build_silver_df(spark, spec, batch_id=batch_id)
    return upsert_with_metrics(
        df_silver,
        spark,
        "silver",
        spec.name,
        table_id("silver", spec.name),
        list(spec.keys),
    )
