"""Unit tests for the Bronze/Silver metadata loader, validation, and generic engine."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

from common.engine import build_bronze_payload_schema, parse_bronze_kafka_df
from common.metadata import (
    BRONZE_METADATA_COLUMNS,
    MetadataError,
    bronze_tables,
    load_metadata,
    silver_tables,
)


def _write_yaml(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")


# ---- metadata loader & validation (no Spark) ---------------------------------------------
def test_repo_metadata_loads_cleanly():
    bronze, silver = load_metadata()
    assert len(bronze) == 16
    assert len(silver) == 14
    assert bronze["olist_orders"].topic == "olist.public.olist_orders"
    assert silver["olist_customers"].bronze_sources == ("olist_customers", "olist_geolocation")
    assert silver["olist_products"].bronze_sources == ("olist_products", "product_category_translation")


def test_disabled_tables_are_excluded(tmp_path):
    _write_yaml(
        tmp_path / "bronze" / "t_raw.yml",
        {"table": "t_raw", "source": {"topic": "db.public.t_raw"}, "keys": ["id"], "columns": {"id": "string"}},
    )
    _write_yaml(
        tmp_path / "bronze" / "t_off.yml",
        {"table": "t_off", "enabled": False, "source": {"topic": "db.public.t_off"}, "columns": {"id": "string"}},
    )
    _write_yaml(
        tmp_path / "silver" / "t_clean.yml",
        {"table": "t_clean", "source": "t_raw", "keys": ["id"], "columns": {"id": {"transform": "trim"}}},
    )
    _write_yaml(
        tmp_path / "silver" / "t_clean_off.yml",
        {"table": "t_clean_off", "enabled": False, "source": "t_raw", "keys": ["id"], "columns": {"id": {}}},
    )
    bronze, silver = load_metadata(tmp_path)
    assert set(bronze) == {"t_raw"}
    assert set(silver) == {"t_clean"}


def test_validation_catches_bad_metadata(tmp_path):
    _write_yaml(
        tmp_path / "bronze" / "bad.yml",
        {
            "table": "wrong_name",
            "source": {"topic": "no_dot"},
            "keys": ["missing_key"],
            "columns": {"_reserved": "string", "id": "not_a_type!"},
        },
    )
    _write_yaml(
        tmp_path / "silver" / "bad_silver.yml",
        {
            "table": "bad_silver",
            "source": "unknown_bronze",
            "keys": ["id"],
            "columns": {"id": {"transform": "unknown_fn"}, "_batch_id": {"from": "id"}},
        },
    )
    with pytest.raises(MetadataError) as exc:
        load_metadata(tmp_path)
    msg = str(exc.value)
    assert "must equal the file name" in msg
    assert "invalid Spark type" in msg
    assert "reserved" in msg
    assert "unknown_bronze" in msg
    assert "unknown transform" in msg


# ---- bronze engine (Spark) ---------------------------------------------------------------
def test_parse_bronze_kafka_df_attaches_metadata_columns(spark):
    spec = bronze_tables()["olist_customers"]
    schema = build_bronze_payload_schema(spec)
    assert [f.name for f in schema.fields] == list(spec.columns)

    payload = json.dumps(
        {
            "payload": {
                "before": None,
                "after": {
                    "customer_id": "c1",
                    "customer_unique_id": "u1",
                    "customer_zip_code_prefix": "01001",
                    "customer_city": "sao paulo",
                    "customer_state": "sp",
                },
                "op": "c",
                "ts_ms": 1700000000000,
            }
        }
    )
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    df_kafka = spark.createDataFrame(
        [(spec.topic, 2, 42, now, payload.encode("utf-8"))],
        "topic string, partition int, offset long, timestamp timestamp, value binary",
    )

    df_out = parse_bronze_kafka_df(df_kafka, spec, batch_id="dag_run_123")
    for col_name in BRONZE_METADATA_COLUMNS:
        assert col_name in df_out.columns

    (row,) = df_out.collect()
    assert row["op"] == "c"
    assert row["ts_ms"] == 1700000000000
    assert row["after"]["customer_id"] == "c1"
    assert row["_source_topic"] == "olist.public.olist_customers"
    assert row["_kafka_partition"] == 2
    assert row["_kafka_offset"] == 42
    assert row["_ingested_at"] is not None
    assert row["_batch_id"] == "dag_run_123"


def test_silver_metadata_covers_all_silver_tables():
    specs = silver_tables()
    assert "olist_customers" in specs
    assert "click_events" in specs
    assert all(spec.keys for spec in specs.values())


def test_silver_engine_override_validation(tmp_path):
    _write_yaml(
        tmp_path / "bronze" / "t_raw.yml",
        {"table": "t_raw", "source": {"topic": "db.public.t_raw"}, "keys": ["id"], "columns": {"id": "string"}},
    )
    _write_yaml(
        tmp_path / "silver" / "t_duck.yml",
        {"table": "t_duck", "source": "t_raw", "engine": "duckdb", "keys": ["id"], "columns": {"id": {}}},
    )
    _write_yaml(
        tmp_path / "silver" / "t_spark.yml",
        {"table": "t_spark", "source": "t_raw", "engine": "spark", "keys": ["id"], "columns": {"id": {}}},
    )
    _write_yaml(
        tmp_path / "silver" / "t_default.yml",
        {"table": "t_default", "source": "t_raw", "keys": ["id"], "columns": {"id": {}}},
    )
    _, silver = load_metadata(tmp_path)
    assert silver["t_duck"].engine == "duckdb"
    assert silver["t_spark"].engine == "spark"
    assert silver["t_default"].engine is None

    bad_dir = tmp_path / "invalid"
    _write_yaml(
        bad_dir / "bronze" / "t_raw.yml",
        {"table": "t_raw", "source": {"topic": "db.public.t_raw"}, "keys": ["id"], "columns": {"id": "string"}},
    )
    _write_yaml(
        bad_dir / "silver" / "t_bad.yml",
        {"table": "t_bad", "source": "t_raw", "engine": "polars", "keys": ["id"], "columns": {"id": {}}},
    )
    with pytest.raises(MetadataError) as exc:
        load_metadata(bad_dir)
    assert "engine must be one of" in str(exc.value)


def test_resolve_engine_precedence(monkeypatch):
    from common.config import resolve_engine

    monkeypatch.delenv("PROCESSING_ENGINE", raising=False)
    assert resolve_engine() == "spark"
    assert resolve_engine(table_engine="duckdb") == "duckdb"
    assert resolve_engine(cli_engine="spark", table_engine="duckdb") == "spark"

    monkeypatch.setenv("PROCESSING_ENGINE", "duckdb")
    assert resolve_engine() == "duckdb"
    assert resolve_engine(table_engine="spark") == "spark"
    assert resolve_engine(cli_engine="duckdb", table_engine="spark") == "duckdb"

    with pytest.raises(ValueError, match="Invalid processing engine"):
        resolve_engine(cli_engine="invalid")
