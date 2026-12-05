"""Generic Spark entry point for metadata-driven Silver tables.

Usage:
    spark-submit /opt/spark/app/jobs/silver/run_silver.py --table olist_orders [--batch-id <id>]
    spark-submit /opt/spark/app/jobs/silver/run_silver.py                      # all enabled tables
"""

from __future__ import annotations

import argparse
import sys

from common.config import create_spark_session, get_logger
from common.engine import run_silver
from common.metadata import silver_tables

logger = get_logger("jobs.silver")


def run(spark, table_name: str | None = None, batch_id: str | None = None) -> None:
    specs = silver_tables()
    targets = [table_name] if table_name else list(specs)
    for name in targets:
        if name not in specs:
            raise KeyError(f"Unknown silver table: {name}")
        run_silver(spark, name, batch_id=batch_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Metadata-driven Bronze -> Silver runner")
    parser.add_argument("--table", help="Single silver table name to process (default: all enabled)")
    parser.add_argument("--batch-id", help="Pipeline batch identifier (defaults to Airflow run_id or 'manual')")
    args = parser.parse_args()

    app_name = f"B2S_{args.table}" if args.table else "B2S_All"
    spark = create_spark_session(app_name)
    try:
        run(spark, table_name=args.table, batch_id=args.batch_id)
    except Exception:
        logger.exception("Silver job failed (table=%s)", args.table or "ALL")
        sys.exit(1)
    finally:
        spark.stop()
