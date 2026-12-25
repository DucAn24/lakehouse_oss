"""dbt-duckdb plugin that reads Silver and commits Gold Iceberg v2 tables via PyIceberg.

Works identically against:
  - Apache Polaris REST catalog (`ICEBERG_CATALOG_TYPE=rest`, default in Docker) so Trino serves
    gold tables immediately with zero registration step.
  - Local SQLite PyIceberg `SqlCatalog` (`ICEBERG_CATALOG_TYPE=sqlite`) for Docker-free tests.
"""

from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from dbt.adapters.duckdb.plugins import BasePlugin
from dbt.adapters.duckdb.utils import SourceConfig, TargetConfig

from common.config import CATALOG
from common.duckdb_catalog import (
    append_rows_duckdb,
    create_or_replace_duckdb,
    load_iceberg_catalog,
    read_table_arrow,
)

logger = logging.getLogger(__name__)


class Plugin(BasePlugin):
    """PyIceberg-backed load/store plugin for dbt-duckdb."""

    def initialize(self, plugin_config: dict[str, Any]) -> None:
        self._lock = threading.Lock()
        self._schemas_ready = False
        self._catalog = load_iceberg_catalog()
        if self.creds and getattr(self.creds, "external_root", None):
            Path(self.creds.external_root).mkdir(parents=True, exist_ok=True)

    def configure_connection(self, conn) -> None:
        conn.execute("SET TimeZone = 'UTC'")

    def configure_cursor(self, cursor) -> None:
        """Select the attached catalog and ensure medallion schemas exist (idempotent, thread-safe)."""
        with self._lock:
            dbs = {row[0] for row in cursor.execute("SELECT database_name FROM duckdb_databases()").fetchall()}
            if CATALOG not in dbs:
                return
            if not self._schemas_ready:
                cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
                cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")
                cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.monitoring")
                self._schemas_ready = True
            cursor.execute(f"USE {CATALOG}")

    def load(self, source_config: SourceConfig) -> pa.Table:
        ident = f"{CATALOG}.{source_config.schema}.{source_config.identifier}"
        return read_table_arrow(self._catalog, ident)

    def store(self, target_config: TargetConfig) -> None:
        path = Path(target_config.location.path)
        arrow_table = pq.read_table(path)
        if target_config.wrote_sentinel:
            arrow_table = arrow_table.slice(0, 0)

        cfg = target_config.config or {}
        write_mode = cfg.get("write_mode", "overwrite")
        iceberg_table = cfg.get("iceberg_table")

        if write_mode == "append" and iceberg_table:
            try:
                with self._lock:
                    append_rows_duckdb(self._catalog, arrow_table, iceberg_table)
            except Exception:
                logger.warning("Failed to append metrics to %s — continuing", iceberg_table, exc_info=True)
            finally:
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
            return

        rel = target_config.relation
        ident = iceberg_table or f"{CATALOG}.{rel.schema}.{rel.identifier}"
        raw_props = cfg.get("properties") or {}
        props: dict[str, str] = {}
        for key, value in raw_props.items():
            norm_key = "format-version" if key == "format_version" else str(key)
            props[norm_key] = str(value)

        with self._lock:
            create_or_replace_duckdb(self._catalog, arrow_table, ident, properties=props or None)
