"""Tests for the Catalog API (catalog-api/app.py).

The catalog-api/ service depends on pyiceberg which is only installed in
Docker.  These tests mock the entire import chain before loading the app.
"""

import os
import sys
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

fastapi = pytest.importorskip("fastapi", reason="fastapi not installed")
pytest.importorskip("yaml", reason="pyyaml not installed")

CATALOG_API_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, "catalog-api"))


def _stub_module(name: str) -> ModuleType:
    mod = ModuleType(name)
    sys.modules[name] = mod
    return mod


def _ensure_stubs():
    stubs = [
        "pyiceberg", "pyiceberg.catalog", "pyiceberg.exceptions", "pyiceberg.table",
    ]
    for name in stubs:
        if name not in sys.modules:
            m = _stub_module(name)
            if name == "pyiceberg.catalog":
                m.Catalog = MagicMock
                m.load_catalog = MagicMock
            elif name == "pyiceberg.exceptions":
                m.NoSuchTableError = type("NoSuchTableError", (Exception,), {})
            elif name == "pyiceberg.table":
                m.Table = MagicMock


def _fake_table_info():
    return {
        "name": "dim_customer",
        "layer": "gold",
        "identifier": "lakehouse.gold.dim_customer",
        "path": "s3://lakehouse/gold/dim_customer",
        "description": "Customer dimension",
        "columns": [
            {"column": "customer_sk", "type": "bigint", "description": "", "fk": "", "tests": []},
        ],
        "column_count": 1,
        "row_count": 100,
        "dq_score": 95,
        "dq_last_checked": "2026-01-01T00:00:00",
        "primary_keys": ["customer_sk"],
    }


def _make_app():
    # Put CATALOG_API_DIR first on sys.path and clear any conflicting app/core modules
    sys.path[:] = [p for p in sys.path if p != CATALOG_API_DIR]
    sys.path.insert(0, CATALOG_API_DIR)

    _ensure_stubs()

    for mod_name in list(sys.modules):
        if mod_name in ("app", "core") or mod_name.startswith("core."):
            sys.modules.pop(mod_name, None)

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.description = [("count",)]
    mock_cursor.fetchall.return_value = [(42,)]
    mock_conn.cursor.return_value = mock_cursor

    with patch("trino.dbapi.connect", return_value=mock_conn):
        import app as app_mod  # noqa: E402

    info = _fake_table_info()

    mock_store = MagicMock()
    mock_store.all_tables.return_value = [info]
    mock_store.get_table.return_value = info
    mock_store.sample.return_value = {"columns": ["customer_sk"], "data": [{"customer_sk": 1}], "count": 1}
    mock_store.stats.return_value = {"total_tables": 44, "layers": {"bronze": 16, "silver": 14, "gold": 14}}
    mock_store.search.return_value = [info]
    mock_store.invalidate.return_value = None

    mock_lineage_obj = MagicMock()
    mock_lineage_obj.full_graph.return_value = {
        "nodes": [{"id": "gold/dim_customer", "label": "dim_customer", "layer": "gold", "table": "dim_customer"}],
        "edges": [],
    }
    mock_lineage_obj.table_lineage.return_value = {
        "nodes": [{"id": "gold/dim_customer", "label": "dim_customer", "layer": "gold", "table": "dim_customer"}],
        "edges": [],
        "upstream": [],
        "downstream": [],
        "focus": ["gold/dim_customer"],
    }
    mock_lineage_obj.invalidate.return_value = None

    mock_iceberg = MagicMock()
    mock_iceberg.snapshots.return_value = [
        {
            "snapshot_id": 123456789,
            "parent_id": None,
            "committed_at": "2026-01-01T00:00:00+00:00",
            "operation": "append",
            "is_current": True,
            "added_records": 100,
            "deleted_records": 0,
            "total_records": 100,
            "added_files": 1,
            "total_files": 1,
            "total_size_bytes": 4096,
            "summary": {},
        },
    ]
    mock_iceberg.history.return_value = [
        {"snapshot_id": 123456789, "made_current_at": "2026-01-01T00:00:00+00:00"},
    ]
    mock_iceberg.table_properties.return_value = {
        "identifier": "lakehouse.gold.dim_customer",
        "location": "s3://lakehouse/gold/dim_customer",
        "metadata_location": "s3://lakehouse/gold/dim_customer/metadata/v1.metadata.json",
        "format_version": 2,
        "table_uuid": "abcdef12-3456-7890-abcd-ef1234567890",
        "last_updated": "2026-01-01T00:00:00+00:00",
        "current_snapshot_id": 123456789,
        "snapshot_count": 1,
        "partition_spec": [],
        "sort_order": [],
        "properties": {"write.format.default": "parquet"},
    }
    mock_iceberg.identifier.side_effect = lambda layer, t: f"lakehouse.{layer}.{t}"
    mock_iceberg.invalidate.return_value = None
    mock_iceberg.NoSuchTableError = type("NoSuchTableError", (Exception,), {})

    app_mod.store = mock_store
    app_mod.lineage = mock_lineage_obj
    app_mod.iceberg = mock_iceberg

    return app_mod.app


@pytest.fixture()
def client():
    app_obj = _make_app()
    from fastapi.testclient import TestClient

    return TestClient(app_obj)


class TestHealth:
    def test_health(self, client):
        assert client.get("/health").status_code == 200


class TestTables:
    def test_list_tables(self, client):
        resp = client.get("/tables")
        assert resp.status_code == 200
        assert resp.json()["count"] >= 1

    def test_list_tables_by_layer(self, client):
        assert client.get("/tables?layer=gold").status_code == 200

    def test_get_table_detail(self, client):
        resp = client.get("/tables/gold/dim_customer")
        assert resp.status_code == 200
        assert resp.json()["name"] == "dim_customer"

    def test_sample(self, client):
        assert client.get("/tables/gold/dim_customer/sample?limit=5").status_code == 200


class TestIceberg:
    def test_snapshots(self, client):
        resp = client.get("/tables/gold/dim_customer/snapshots")
        assert resp.status_code == 200
        assert resp.json()["count"] >= 1

    def test_history(self, client):
        resp = client.get("/tables/gold/dim_customer/history")
        assert resp.status_code == 200
        assert len(resp.json()["history"]) >= 1

    def test_properties(self, client):
        resp = client.get("/tables/gold/dim_customer/properties")
        assert resp.status_code == 200
        body = resp.json()
        assert body["format_version"] == 2
        assert "partition_spec" in body


class TestSearch:
    def test_search(self, client):
        assert client.get("/search?q=customer").status_code == 200


class TestCatalogApiKeyAuth:
    def test_requires_key_when_configured(self, monkeypatch):
        monkeypatch.setenv("API_KEY", "cat-secret")
        app_obj = _make_app()
        from fastapi.testclient import TestClient

        tc = TestClient(app_obj)
        assert tc.get("/health").status_code == 200
        assert tc.get("/tables").status_code == 401
        assert tc.get("/tables", headers={"X-API-Key": "cat-secret"}).status_code == 200


class TestLineage:
    def test_full_lineage(self, client):
        resp = client.get("/lineage")
        assert resp.status_code == 200
        assert "nodes" in resp.json()

    def test_table_lineage(self, client):
        assert client.get("/lineage/dim_customer").status_code == 200


class TestStats:
    def test_stats(self, client):
        resp = client.get("/stats")
        assert resp.status_code == 200
        assert "total_tables" in resp.json()


class TestCache:
    def test_invalidate_requires_header(self, client):
        assert client.post("/cache/invalidate").status_code == 403

    def test_invalidate_with_correct_header(self, client):
        resp = client.post("/cache/invalidate", headers={"X-Requested-With": "catalog-portal"})
        assert resp.status_code == 200


class TestLineageBuilder:
    def test_derives_postgres_sources_lookups_and_gold_refs(self, monkeypatch):
        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
        monkeypatch.setenv("TABLES_PY_PATH", os.path.join(repo_root, "spark", "app", "common", "tables.py"))
        monkeypatch.setenv("DBT_MODELS_DIR", os.path.join(repo_root, "dbt", "models"))

        _make_app()
        from core.lineage import LineageGraph

        graph = LineageGraph().full_graph()
        node_ids = {n["id"] for n in graph["nodes"]}
        edges = {(e["source"], e["target"]) for e in graph["edges"]}

        # Real Postgres source nodes from _BRONZE_TOPICS, not a bogus "source/lakehouse" node
        assert "source/olist" in node_ids
        assert "source/clickstream" in node_ids
        assert "source/lakehouse" not in node_ids
        assert ("source/olist", "bronze/olist_orders") in edges
        assert ("source/clickstream", "bronze/click_orders") in edges

        # Bronze lookup tables feed their silver consumers
        assert ("bronze/olist_geolocation", "silver/olist_customers") in edges
        assert ("bronze/olist_geolocation", "silver/olist_sellers") in edges
        assert ("bronze/product_category_translation", "silver/olist_products") in edges

        # Gold-to-gold ref() edges resolve to gold nodes, never fake silver nodes
        assert ("gold/dim_customer", "gold/fact_orders") in edges
        assert "silver/dim_customer" not in node_ids

    def test_jdbc_bronze_tables_appear_in_lineage(self, monkeypatch, tmp_path):
        import yaml

        (tmp_path / "bronze").mkdir()
        (tmp_path / "silver").mkdir()
        (tmp_path / "bronze" / "erp_invoices.yml").write_text(
            yaml.safe_dump(
                {
                    "table": "erp_invoices",
                    "source": {"jdbc": {"connection": "erp", "table": "public.invoices"}},
                    "columns": {"id": "int"},
                }
            ),
            encoding="utf-8",
        )
        (tmp_path / "bronze" / "erp_summary.yml").write_text(
            yaml.safe_dump(
                {
                    "table": "erp_summary",
                    "source": {"jdbc": {"connection": "erp", "query": "SELECT id FROM public.invoices"}},
                    "columns": {"id": "int"},
                }
            ),
            encoding="utf-8",
        )
        monkeypatch.setenv("METADATA_DIR", str(tmp_path))
        monkeypatch.setenv("TABLES_PY_PATH", str(tmp_path / "missing_tables.py"))
        monkeypatch.setenv("DBT_MODELS_DIR", str(tmp_path / "missing_dbt"))

        _make_app()
        from core.lineage import LineageGraph

        graph = LineageGraph().full_graph()
        node_ids = {n["id"] for n in graph["nodes"]}
        edges = {(e["source"], e["target"]) for e in graph["edges"]}

        assert "source/erp" in node_ids
        assert ("source/erp", "bronze/erp_invoices") in edges
        assert ("source/erp", "bronze/erp_summary") in edges


class TestMetadataRowCounts:
    def test_populates_bronze_silver_gold_row_counts_from_iceberg(self, monkeypatch):
        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
        monkeypatch.setenv("TABLES_PY_PATH", os.path.join(repo_root, "spark", "app", "common", "tables.py"))
        monkeypatch.setenv("DBT_MODELS_DIR", os.path.join(repo_root, "dbt", "models"))

        _make_app()
        import core.metadata as meta_mod

        fake_counts = {
            ("bronze", "olist_orders"): 500,
            ("silver", "olist_orders"): 480,
            ("gold", "fact_orders"): 1200,
        }
        with (
            patch.object(meta_mod, "_describe_table", return_value=[]),
            patch.object(meta_mod, "_load_dq_scores", return_value={}),
            patch.object(meta_mod.iceberg, "location", return_value="s3://lakehouse/x"),
            patch.object(meta_mod.iceberg, "total_records", side_effect=lambda layer, tbl: fake_counts.get((layer, tbl))),
        ):
            ms = meta_mod.MetadataStore()
            ms._build()

        bronze_orders = ms._table_index["bronze/olist_orders"]
        silver_orders = ms._table_index["silver/olist_orders"]
        gold_orders = ms._table_index["gold/fact_orders"]

        assert bronze_orders["row_count"] == 500
        assert silver_orders["row_count"] == 480
        assert gold_orders["row_count"] == 1200
        assert ms._stats["total_gold_rows"] == 1200
        # Primary keys only attached to silver, not bronze
        assert bronze_orders["primary_keys"] == []
        assert silver_orders["primary_keys"] == ["order_id"]
