"""Metadata-driven Kafka -> Bronze batch ingestion.

Table schemas, Debezium topics, and repartition settings are loaded from
``spark/app/metadata/bronze/*.yml`` (tables with ``source: {topic: ...}``; JDBC sources are loaded
by ``jdbc_to_bronze.py``). Every bronze row receives the standard bronze
technical metadata columns (``_source_topic``, ``_kafka_partition``, ``_kafka_offset``,
``_kafka_timestamp``, ``_ingested_at``, ``_batch_id``).
"""

from __future__ import annotations

import argparse
import sys
import time

from common.catalog import create_or_replace
from common.config import KAFKA_BOOTSTRAP, create_spark_session, get_logger
from common.connections import KafkaConnection
from common.engine import parse_bronze_kafka_df
from common.metadata import BronzeTable, bronze_by_topic, kafka_bronze_tables
from common.metrics import record_metric
from common.tables import table_id

logger = get_logger("kafka_to_bronze")


def process_topic_batch(spark, spec: BronzeTable, batch_id: str | None = None) -> None:
    """Read a single Kafka topic in batch mode and write it to its Bronze Iceberg table."""
    logger.info("Processing topic: %s -> bronze.%s", spec.topic, spec.name)
    start = time.time()

    df_kafka = KafkaConnection(KAFKA_BOOTSTRAP).read(spark, topic=spec.topic)

    # Check if empty efficiently using Spark's built-in isEmpty (no JSON parsing on driver needed)
    if df_kafka.isEmpty():
        logger.warning("No records found for %s -- skipping", spec.topic)
        return

    # Repartition to split a large single Kafka partition into smaller partitions (e.g. geolocation 1M rows).
    df_kafka = df_kafka.repartition(spec.repartition)
    df_parsed = parse_bronze_kafka_df(df_kafka, spec, batch_id=batch_id)

    bronze_table = table_id("bronze", spec.name)

    try:
        create_or_replace(df_parsed, bronze_table)
        row_count = spark.table(bronze_table).count()
        duration = round(time.time() - start, 2)
        record_metric(
            spark,
            "bronze",
            spec.name,
            row_count=row_count,
            duration_sec=duration,
            status="success",
            write_mode="overwrite",
            rows_inserted=row_count,
        )
        logger.info("Overwrote %s with %s (%d rows in %.2fs)", bronze_table, spec.topic, row_count, duration)
    except Exception as exc:
        duration = round(time.time() - start, 2)
        record_metric(
            spark,
            "bronze",
            spec.name,
            row_count=-1,
            duration_sec=duration,
            status="failed",
            error_message=str(exc),
            write_mode="overwrite",
        )
        logger.exception("Failed to write to %s", spec.topic)
        raise


def _resolve_target(target: str) -> BronzeTable | None:
    tables = kafka_bronze_tables()
    if target in tables:
        return tables[target]
    spec = bronze_by_topic().get(target)
    return spec if spec is not None and spec.source_type == "kafka" else None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Metadata-driven Kafka to Bronze batch ingestion")
    parser.add_argument("--table", help="Single table name or topic name to process (e.g. olist_orders)")
    parser.add_argument("--batch-id", help="Pipeline batch identifier (defaults to Airflow run_id or 'manual')")
    args = parser.parse_args()

    spark = create_spark_session("LakehouseKafkaToBronze")

    try:
        if args.table:
            spec = _resolve_target(args.table)
            if spec is None:
                logger.error("Unknown Kafka bronze table or topic: %s", args.table)
                sys.exit(1)
            process_topic_batch(spark, spec, batch_id=args.batch_id)
            logger.info("Single topic processing completed: %s", spec.topic)
        else:
            specs = kafka_bronze_tables()
            failed: list[str] = []
            for spec in specs.values():
                try:
                    process_topic_batch(spark, spec, batch_id=args.batch_id)
                except Exception:
                    failed.append(spec.topic)
                    logger.exception("Failed to process topic: %s", spec.topic)

            logger.info("Batch summary: %d/%d topics succeeded", len(specs) - len(failed), len(specs))
            if failed:
                logger.error("Failed topics: %s", ", ".join(failed))
                sys.exit(1)
            logger.info("Kafka to Bronze batch processing completed successfully")
    except Exception:
        logger.exception("Kafka to Bronze processing failed")
        sys.exit(1)
    finally:
        spark.stop()
