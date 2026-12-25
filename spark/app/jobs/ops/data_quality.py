"""Data quality gate for one layer (called by Airflow ``dq_<layer>`` tasks).

    spark-submit jobs/ops/data_quality.py --layer silver [--table olist_orders]
    python jobs/ops/data_quality.py --engine duckdb --layer silver [--table olist_orders]
    spark-submit jobs/ops/data_quality.py --layer bronze --source jdbc   # only JDBC-ingested bronze tables

Exits 1 when any check fails so the downstream layer does not run.
Rules live in ``common/quality/`` (Spark) and ``common/duckdb_quality.py`` (DuckDB).
"""

from __future__ import annotations

import argparse
import sys

from common.config import PROCESSING_ENGINES, get_logger, resolve_engine
from common.metadata import bronze_tables
from common.tables import TABLES

logger = get_logger("data_quality")


def main(
    layer: str,
    table: str | None = None,
    source: str | None = None,
    engine: str | None = None,
) -> None:
    eff_engine = resolve_engine(cli_engine=engine)
    if eff_engine == "duckdb":
        from common.duckdb_quality import run_quality_checks_duckdb

        if not run_quality_checks_duckdb(layer, table=table, source=source):
            logger.error("%s quality gate FAILED [duckdb]", layer.capitalize())
            sys.exit(1)
        logger.info("%s quality gate PASSED [duckdb]", layer.capitalize())
        return

    from common.config import create_spark_session
    from common.quality import CHECKS, run_quality_checks

    # Session first: the rule definitions use pyspark `col()`, which needs an active SparkContext.
    spark = create_spark_session(f"DQ_{layer.capitalize()}" + (f"_{table}" if table else ""))
    try:
        all_checks = CHECKS[layer]()
        if table and table not in all_checks:
            logger.error("Unknown %s table: %s", layer, table)
            sys.exit(1)
        checks = {table: all_checks[table]} if table else all_checks
        if source:
            if layer != "bronze":
                logger.error("--source only applies to the bronze layer")
                sys.exit(1)
            names = {n for n, spec in bronze_tables().items() if spec.source_type == source}
            checks = {n: c for n, c in checks.items() if n in names}
            if not checks:
                logger.info("No enabled %s bronze tables -- nothing to check", source)
                return

        if not run_quality_checks(spark, layer, checks):
            logger.error("%s quality gate FAILED", layer.capitalize())
            sys.exit(1)
        logger.info("%s quality gate PASSED", layer.capitalize())
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data quality gate (Spark | DuckDB)")
    parser.add_argument("--layer", required=True, choices=list(TABLES))
    parser.add_argument("--table", help="Validate only this single table in the chosen layer")
    parser.add_argument("--source", choices=["kafka", "jdbc"], help="bronze only: validate tables of one ingestion type")
    parser.add_argument(
        "--engine",
        choices=list(PROCESSING_ENGINES),
        default=None,
        help="Override processing engine (default: PROCESSING_ENGINE env, else spark)",
    )
    args = parser.parse_args()

    main(args.layer, args.table, args.source, args.engine)
