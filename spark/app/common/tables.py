"""Single registry of every lakehouse table: layer -> table name -> Iceberg identifier.

Identifiers are `<catalog>.<layer>.<table>` in the Polaris catalog (common.config.CATALOG), the same
names Spark, Trino/dbt and every other Iceberg client use.

Bronze and Silver tables (including Debezium topics and silver MERGE keys) are loaded from the
YAML metadata files under ``spark/app/metadata/`` via ``common.metadata``. Gold tables correspond
to the dbt models under ``dbt/models/``.
"""

from __future__ import annotations

from common.config import CATALOG
from common.metadata import bronze_tables, silver_tables

_GOLD_TABLES = [
    "dim_date",
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_device",
    "dim_traffic_source",
    "dim_click_customer",
    "dim_click_product",
    "fact_orders",
    "fact_reviews",
    "fact_click_orders",
    "fact_sessions",
    "fact_clickstream_events",
    "fact_click_reviews",
]

_bronze = bronze_tables()
_silver = silver_tables()

# Bronze table name -> Debezium Kafka topic (driven by metadata/bronze/*.yml).
BRONZE_TOPICS: dict[str, str] = {name: spec.topic for name, spec in _bronze.items()}

# Business key of each silver table: MERGE key of `common.writers.upsert_with_metrics`
# and DQ primary key (driven by metadata/silver/*.yml).
SILVER_KEYS: dict[str, list[str]] = {name: list(spec.keys) for name, spec in _silver.items()}

TABLES: dict[str, dict[str, str]] = {
    "bronze": {name: f"{CATALOG}.bronze.{name}" for name in _bronze},
    "silver": {name: f"{CATALOG}.silver.{name}" for name in _silver},
    "gold": {name: f"{CATALOG}.gold.{name}" for name in _GOLD_TABLES},
}

LAYERS = tuple(TABLES)


def table_id(layer: str, table: str) -> str:
    """Iceberg identifier `<catalog>.<layer>.<table>` of a registered table."""
    return TABLES[layer][table]


def select_tables(layer: str, table: str | None = None) -> dict[str, str]:
    """All tables of a layer, or just one (raises KeyError for an unknown table)."""
    tables = TABLES[layer]
    if table is None:
        return dict(tables)
    if table not in tables:
        raise KeyError(f"Unknown {layer} table: {table}")
    return {table: tables[table]}


# Pipeline observability tables (written by common.metrics / common.quality, and by dbt's
# record_run_metrics hook), read by Trino + Grafana. Not a "layer": they have no jobs or DQ rules
# of their own.
MONITORING_SCHEMA = "monitoring"
METRICS_TABLE = f"{CATALOG}.{MONITORING_SCHEMA}.pipeline_metrics"
QUALITY_LOG_TABLE = f"{CATALOG}.{MONITORING_SCHEMA}.data_quality_log"
MONITORING_TABLES: dict[str, str] = {
    "pipeline_metrics": METRICS_TABLE,
    "data_quality_log": QUALITY_LOG_TABLE,
}
