"""Generic dual-engine (Spark | DuckDB) entry point for metadata-driven Silver tables.

Usage:
    spark-submit /opt/spark/app/jobs/silver/run_silver.py --table olist_orders [--batch-id <id>]
    python /opt/spark/app/jobs/silver/run_silver.py --engine duckdb --table olist_orders [--batch-id <id>]
    python /opt/spark/app/jobs/silver/run_silver.py [--engine spark|duckdb]   # all enabled tables

Engine precedence: ``--engine`` CLI flag > ``engine:`` in table YAML > ``PROCESSING_ENGINE`` env > ``spark``.
"""

from __future__ import annotations

import argparse
import sys

from common.config import PROCESSING_ENGINES, get_logger, resolve_engine
from common.metadata import silver_tables

logger = get_logger("jobs.silver")


def run(spark, table_name: str | None = None, batch_id: str | None = None) -> None:
    """Run one or all enabled silver tables using an existing SparkSession."""
    from common.engine import run_silver

    specs = silver_tables()
    targets = [table_name] if table_name else list(specs)
    for name in targets:
        if name not in specs:
            raise KeyError(f"Unknown silver table: {name}")
        run_silver(spark, name, batch_id=batch_id)


def run_cli(
    table_name: str | None = None,
    batch_id: str | None = None,
    engine: str | None = None,
) -> None:
    """Resolve target tables and run each with its configured engine (DuckDB and/or Spark)."""
    specs = silver_tables()
    targets = [table_name] if table_name else list(specs)
    duckdb_targets: list[str] = []
    spark_targets: list[str] = []

    for name in targets:
        if name not in specs:
            raise KeyError(f"Unknown silver table: {name}")
        eff_engine = resolve_engine(cli_engine=engine, table_engine=specs[name].engine)
        if eff_engine == "duckdb":
            duckdb_targets.append(name)
        else:
            spark_targets.append(name)

    if duckdb_targets:
        from common.duckdb_catalog import create_duckdb_connection, load_iceberg_catalog
        from common.duckdb_engine import run_silver_duckdb

        con = create_duckdb_connection()
        catalog = load_iceberg_catalog()
        try:
            for name in duckdb_targets:
                logger.info("Running silver.%s with engine=duckdb", name)
                run_silver_duckdb(name, batch_id=batch_id, con=con, catalog=catalog)
        finally:
            con.close()

    if spark_targets:
        from common.config import create_spark_session
        from common.engine import run_silver

        app_name = f"B2S_{spark_targets[0]}" if len(spark_targets) == 1 else "B2S_All"
        spark = create_spark_session(app_name)
        try:
            for name in spark_targets:
                logger.info("Running silver.%s with engine=spark", name)
                run_silver(spark, name, batch_id=batch_id)
        finally:
            spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Metadata-driven Bronze -> Silver runner (Spark | DuckDB)")
    parser.add_argument("--table", help="Single silver table name to process (default: all enabled)")
    parser.add_argument("--batch-id", help="Pipeline batch identifier (defaults to Airflow run_id or 'manual')")
    parser.add_argument(
        "--engine",
        choices=list(PROCESSING_ENGINES),
        default=None,
        help="Override processing engine (default: table YAML `engine`, else PROCESSING_ENGINE env, else spark)",
    )
    args = parser.parse_args()

    try:
        run_cli(table_name=args.table, batch_id=args.batch_id, engine=args.engine)
    except Exception:
        logger.exception("Silver job failed (table=%s, engine=%s)", args.table or "ALL", args.engine or "auto")
        sys.exit(1)
