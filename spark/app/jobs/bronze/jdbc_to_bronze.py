"""Metadata-driven database (JDBC) -> Bronze batch ingestion, without Kafka / Debezium CDC.

Loads every enabled bronze table declared with ``source: {jdbc: ...}`` in
``spark/app/metadata/bronze/*.yml`` (or just ``--table``), using its ``load.mode``:

  full         replace the bronze table with the whole source table/query
  incremental  append rows above the watermark (max of ``load.column`` already in bronze)
  period       replace one time window of ``load.column`` (default: the previous period(s), UTC)

The bronze rows have the same Debezium layout as Kafka bronze tables, so silver jobs and DQ rules
are unchanged. See common/jdbc.py for the details.

Examples:
    jdbc_to_bronze.py                                  # every JDBC table, YAML load modes
    jdbc_to_bronze.py --table jdbc_click_events        # one table
    jdbc_to_bronze.py --table jdbc_olist_orders --mode full          # re-initialise an incremental table
    jdbc_to_bronze.py --table jdbc_click_events --mode period --start 2018-01-01 --end 2018-02-01  # backfill
"""

from __future__ import annotations

import argparse
import sys

from common.config import create_spark_session, get_logger
from common.jdbc import ingest_jdbc_table
from common.metadata import LOAD_MODES, jdbc_bronze_tables

logger = get_logger("jdbc_to_bronze")


def _arg(value: str | None) -> str | None:
    """Airflow renders empty params as '' (or 'None'): treat both as not set."""
    return None if value is None or value.strip() in ("", "None", "yaml") else value.strip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Metadata-driven JDBC to Bronze ingestion (full | incremental | period)")
    parser.add_argument("--table", help="Single JDBC bronze table to load (default: all enabled JDBC tables)")
    parser.add_argument("--mode", help=f"Override the YAML load mode: {' | '.join(LOAD_MODES)} (default: YAML)")
    parser.add_argument("--start", help="period mode: window start, inclusive (ISO date/timestamp)")
    parser.add_argument("--end", help="period mode: window end, exclusive (ISO date/timestamp)")
    parser.add_argument("--batch-id", help="Pipeline batch identifier (defaults to Airflow run_id or 'manual')")
    args = parser.parse_args(argv)

    table, mode, start, end = _arg(args.table), _arg(args.mode), _arg(args.start), _arg(args.end)
    if mode is not None and mode not in LOAD_MODES:
        logger.error("Unknown --mode %s (expected one of %s)", mode, ", ".join(LOAD_MODES))
        return 1

    specs = jdbc_bronze_tables()
    if table is not None:
        if table not in specs:
            logger.error("Unknown or disabled JDBC bronze table: %s (known: %s)", table, ", ".join(specs) or "none")
            return 1
        specs = {table: specs[table]}
    if not specs:
        logger.info("No enabled JDBC bronze tables (source: {jdbc: ...}) -- nothing to do")
        return 0

    spark = create_spark_session("LakehouseJdbcToBronze")
    failed: list[str] = []
    try:
        for spec in specs.values():
            try:
                ingest_jdbc_table(spark, spec, mode=mode, start=start, end=end, batch_id=args.batch_id)
            except Exception:
                failed.append(spec.name)
                logger.exception("Failed to load JDBC table: %s", spec.name)
    finally:
        spark.stop()

    logger.info("JDBC batch summary: %d/%d tables succeeded", len(specs) - len(failed), len(specs))
    if failed:
        logger.error("Failed tables: %s", ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
