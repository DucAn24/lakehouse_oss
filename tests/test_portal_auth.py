"""Tests for Portal JWT authentication, Postgres/SQLite user store, RBAC, and Portal JSX imports."""

from __future__ import annotations

import base64
import json
import re
import sys
import time
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

fastapi = pytest.importorskip("fastapi", reason="fastapi not installed")
pytest.importorskip("yaml", reason="pyyaml not installed")

REPO_ROOT = Path(__file__).resolve().parents[1]
API_DIR = str(REPO_ROOT / "api")
CATALOG_API_DIR = str(REPO_ROOT / "catalog-api")
PORTAL_SRC_DIR = REPO_ROOT / "portal" / "src"

TEST_SECRET = "test-portal-jwt-secret-0123456789"


def _stub_module(name: str) -> ModuleType:
    mod = ModuleType(name)
    sys.modules[name] = mod
    return mod


def _ensure_api_stubs() -> None:
    stubs = [
        "langchain_openai", "langchain_core", "langchain_core.tools",
        "langchain_core.messages", "langgraph", "langgraph.prebuilt",
        "dotenv",
    ]
    for name in stubs:
        if name not in sys.modules:
            m = _stub_module(name)
            if name == "langchain_openai":
                m.ChatOpenAI = MagicMock
            elif name == "langchain_core.tools":
                m.tool = lambda *a, **kw: (lambda fn: fn) if not a else a[0]
            elif name == "langchain_core.messages":
                m.HumanMessage = type("HumanMessage", (), {"__init__": lambda self, **kw: None})
                m.AIMessage = type("AIMessage", (), {"__init__": lambda self, **kw: None})
                m.SystemMessage = type("SystemMessage", (), {"__init__": lambda self, **kw: None})
                m.ToolMessage = type("ToolMessage", (), {"__init__": lambda self, **kw: None})
            elif name == "langgraph.prebuilt":
                m.create_react_agent = MagicMock
            elif name == "dotenv":
                m.load_dotenv = lambda **kw: None


def _ensure_catalog_stubs() -> None:
    stubs = ["pyiceberg", "pyiceberg.catalog", "pyiceberg.exceptions", "pyiceberg.table"]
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


def _clear_service_modules() -> None:
    for mod_name in list(sys.modules):
        if mod_name in ("app", "config", "core") or mod_name.startswith("core.") or mod_name.startswith("config."):
            sys.modules.pop(mod_name, None)


def _load_api_app(monkeypatch, tmp_path: Path, *, jwt_secret: str = TEST_SECRET, api_key: str = ""):
    monkeypatch.setenv("AUTH_DB_SQLITE_PATH", str(tmp_path / "portal_auth.db"))
    monkeypatch.setenv("PORTAL_ADMIN_USER", "admin")
    monkeypatch.setenv("PORTAL_ADMIN_PASSWORD", "AdminPass123!")
    if jwt_secret:
        monkeypatch.setenv("PORTAL_JWT_SECRET", jwt_secret)
    else:
        monkeypatch.delenv("PORTAL_JWT_SECRET", raising=False)
    if api_key:
        monkeypatch.setenv("API_KEY", api_key)
    else:
        monkeypatch.delenv("API_KEY", raising=False)
    monkeypatch.delenv("MIMO_API_KEY", raising=False)

    sys.path[:] = [p for p in sys.path if p not in (API_DIR, CATALOG_API_DIR)]
    sys.path.insert(0, API_DIR)
    _ensure_api_stubs()
    _clear_service_modules()

    import app as api_app_mod  # noqa: E402

    api_app_mod.auth_store._initialized_target = None
    api_app_mod.auth_store.ensure_initialized()
    return api_app_mod


def _load_catalog_app(monkeypatch, *, jwt_secret: str = TEST_SECRET, api_key: str = ""):
    if jwt_secret:
        monkeypatch.setenv("PORTAL_JWT_SECRET", jwt_secret)
    else:
        monkeypatch.delenv("PORTAL_JWT_SECRET", raising=False)
    if api_key:
        monkeypatch.setenv("API_KEY", api_key)
    else:
        monkeypatch.delenv("API_KEY", raising=False)

    sys.path[:] = [p for p in sys.path if p not in (API_DIR, CATALOG_API_DIR)]
    sys.path.insert(0, CATALOG_API_DIR)
    _ensure_catalog_stubs()
    _clear_service_modules()

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.description = [("count",)]
    mock_cursor.fetchall.return_value = [(42,)]
    mock_conn.cursor.return_value = mock_cursor

    with patch("trino.dbapi.connect", return_value=mock_conn):
        import app as cat_app_mod  # noqa: E402

    def make_info(layer: str, name: str):
        return {
            "name": name,
            "layer": layer,
            "identifier": f"lakehouse.{layer}.{name}",
            "path": f"s3://lakehouse/{layer}/{name}",
            "description": f"{layer} {name}",
            "columns": [{"column": "id", "type": "bigint", "description": "", "fk": "", "tests": []}],
            "column_count": 1,
            "row_count": 100,
            "dq_score": 98,
            "dq_last_checked": "2026-01-01T00:00:00",
            "primary_keys": ["id"] if layer != "bronze" else [],
        }

    bronze_tbl = make_info("bronze", "olist_orders")
    silver_tbl = make_info("silver", "olist_orders")
    gold_tbl = make_info("gold", "fact_orders")
    all_tbls = [bronze_tbl, silver_tbl, gold_tbl]
    by_key = {(t["layer"], t["name"]): t for t in all_tbls}

    mock_store = MagicMock()
    mock_store.all_tables.side_effect = lambda layer=None: (
        [t for t in all_tbls if t["layer"] == layer] if layer else list(all_tbls)
    )
    mock_store.get_table.side_effect = lambda layer, table: by_key.get((layer, table))
    mock_store.sample.return_value = {"columns": ["id"], "data": [{"id": 1}], "count": 1}
    mock_store.search.return_value = list(all_tbls)
    mock_store.stats.return_value = {
        "total_tables": 3,
        "layers": {"bronze": 1, "silver": 1, "gold": 1},
        "total_gold_rows": 100,
    }

    mock_lineage = MagicMock()
    mock_lineage.full_graph.return_value = {
        "nodes": [
            {"id": "source/olist", "label": "Postgres (Olist)", "layer": "source", "table": ""},
            {"id": "bronze/olist_orders", "label": "olist_orders", "layer": "bronze", "table": "olist_orders"},
            {"id": "silver/olist_orders", "label": "olist_orders", "layer": "silver", "table": "olist_orders"},
            {"id": "gold/fact_orders", "label": "fact_orders", "layer": "gold", "table": "fact_orders"},
        ],
        "edges": [
            {"source": "source/olist", "target": "bronze/olist_orders"},
            {"source": "bronze/olist_orders", "target": "silver/olist_orders"},
            {"source": "silver/olist_orders", "target": "gold/fact_orders"},
        ],
    }

    def table_lineage_fn(table: str):
        if table == "olist_orders":
            return {
                "nodes": [
                    {"id": "bronze/olist_orders", "label": "olist_orders", "layer": "bronze", "table": "olist_orders"},
                    {"id": "silver/olist_orders", "label": "olist_orders", "layer": "silver", "table": "olist_orders"},
                ],
                "edges": [{"source": "bronze/olist_orders", "target": "silver/olist_orders"}],
                "upstream": ["bronze/olist_orders"],
                "downstream": [],
                "focus": ["silver/olist_orders"],
            }
        return {
            "nodes": [
                {"id": "silver/olist_orders", "label": "olist_orders", "layer": "silver", "table": "olist_orders"},
                {"id": "gold/fact_orders", "label": "fact_orders", "layer": "gold", "table": "fact_orders"},
            ],
            "edges": [{"source": "silver/olist_orders", "target": "gold/fact_orders"}],
            "upstream": ["silver/olist_orders"],
            "downstream": [],
            "focus": ["gold/fact_orders"],
        }

    mock_lineage.table_lineage.side_effect = table_lineage_fn

    mock_iceberg = MagicMock()
    mock_iceberg.snapshots.return_value = []
    mock_iceberg.history.return_value = []
    mock_iceberg.table_properties.return_value = {"format_version": 2}
    mock_iceberg.identifier.side_effect = lambda layer, t: f"lakehouse.{layer}.{t}"
    mock_iceberg.NoSuchTableError = type("NoSuchTableError", (Exception,), {})

    cat_app_mod.store = mock_store
    cat_app_mod.lineage = mock_lineage
    cat_app_mod.iceberg = mock_iceberg
    return cat_app_mod.app


def _login_headers(client, username: str, password: str, extra: dict | None = None) -> dict:
    headers = dict(extra or {})
    resp = client.post("/auth/login", json={"username": username, "password": password}, headers=headers)
    assert resp.status_code == 200, resp.text
    token = resp.json()["access_token"]
    return {**headers, "Authorization": f"Bearer {token}"}


class TestSecurityPrimitives:
    def test_password_hashing_and_strength(self, monkeypatch, tmp_path):
        _load_api_app(monkeypatch, tmp_path)
        from core.security import hash_password, validate_password_strength, verify_password

        pw_hash = hash_password("StrongPass99!", iterations=1000)
        assert pw_hash.startswith("pbkdf2_sha256$1000$")
        assert verify_password("StrongPass99!", pw_hash) is True
        assert verify_password("WrongPass99!", pw_hash) is False
        assert verify_password("StrongPass99!", "malformed-hash") is False

        with pytest.raises(ValueError):
            validate_password_strength("short")
        with pytest.raises(ValueError):
            validate_password_strength("x" * 129)

    def test_jwt_create_verify_and_tamper_rejection(self, monkeypatch, tmp_path):
        _load_api_app(monkeypatch, tmp_path)
        from core.security import TokenError, create_access_token, decode_access_token

        user = {"id": 7, "username": "alice", "full_name": "Alice", "role": "analyst", "token_version": 2}
        token, ttl = create_access_token(user, secret=TEST_SECRET, expires_in=600)
        assert ttl == 600
        claims = decode_access_token(token, secret=TEST_SECRET)
        assert claims["sub"] == "7"
        assert claims["role"] == "analyst"
        assert claims["ver"] == 2

        # Wrong secret
        with pytest.raises(TokenError):
            decode_access_token(token, secret="wrong-secret")

        # Tampered payload
        h, p, s = token.split(".")
        tampered_payload = base64.urlsafe_b64encode(
            json.dumps({**claims, "role": "admin"}).encode("utf-8")
        ).rstrip(b"=").decode("ascii")
        with pytest.raises(TokenError):
            decode_access_token(f"{h}.{tampered_payload}.{s}", secret=TEST_SECRET)

        # alg=none rejection
        none_header = base64.urlsafe_b64encode(b'{"alg":"none","typ":"JWT"}').rstrip(b"=").decode("ascii")
        with pytest.raises(TokenError):
            decode_access_token(f"{none_header}.{p}.{s}", secret=TEST_SECRET)

        # Expired token rejection
        expired, _ = create_access_token(user, secret=TEST_SECRET, expires_in=-10)
        with pytest.raises(TokenError):
            decode_access_token(expired, secret=TEST_SECRET)


class TestPortalAuthApi:
    def test_seed_idempotent_and_login_flow(self, monkeypatch, tmp_path):
        app_mod = _load_api_app(monkeypatch, tmp_path, api_key="gw-secret")
        from fastapi.testclient import TestClient

        tc = TestClient(app_mod.app)
        # Re-running ensure_initialized must not duplicate admin
        app_mod.auth_store._initialized_target = None
        app_mod.auth_store.ensure_initialized()
        assert len(app_mod.auth_store.list_users()) == 1

        gw = {"X-API-Key": "gw-secret"}
        assert tc.get("/auth/status", headers=gw).json() == {"auth_enabled": True}

        # Valid X-API-Key alone must NOT bypass JWT authentication
        assert tc.get("/auth/me", headers=gw).status_code == 401
        assert tc.get("/apis", headers=gw).status_code == 401

        # Invalid password & unknown user both return 401
        assert tc.post("/auth/login", json={"username": "admin", "password": "wrong"}, headers=gw).status_code == 401
        assert tc.post("/auth/login", json={"username": "nobody", "password": "wrong"}, headers=gw).status_code == 401

        admin_headers = _login_headers(tc, "admin", "AdminPass123!", gw)
        me = tc.get("/auth/me", headers=admin_headers)
        assert me.status_code == 200
        assert me.json()["user"]["username"] == "admin"
        assert me.json()["user"]["role"] == "admin"

    def test_login_rate_limit(self, monkeypatch, tmp_path):
        app_mod = _load_api_app(monkeypatch, tmp_path)
        from fastapi.testclient import TestClient

        tc = TestClient(app_mod.app)
        for _ in range(10):
            r = tc.post("/auth/login", json={"username": "admin", "password": "bad-password"})
            assert r.status_code == 401
        r_blocked = tc.post("/auth/login", json={"username": "admin", "password": "bad-password"})
        assert r_blocked.status_code == 429

    def test_change_password_revokes_previous_token(self, monkeypatch, tmp_path):
        app_mod = _load_api_app(monkeypatch, tmp_path)
        from fastapi.testclient import TestClient

        tc = TestClient(app_mod.app)
        old_headers = _login_headers(tc, "admin", "AdminPass123!")

        bad = tc.post(
            "/auth/change-password",
            json={"current_password": "wrong", "new_password": "NewPassword456!"},
            headers=old_headers,
        )
        assert bad.status_code == 401

        ok = tc.post(
            "/auth/change-password",
            json={"current_password": "AdminPass123!", "new_password": "NewPassword456!"},
            headers=old_headers,
        )
        assert ok.status_code == 200
        new_token = ok.json()["access_token"]

        # Old token must be rejected because token_version incremented
        assert tc.get("/auth/me", headers=old_headers).status_code == 401
        assert tc.get("/auth/me", headers={"Authorization": f"Bearer {new_token}"}).status_code == 200

    def test_admin_user_crud_and_guardrails(self, monkeypatch, tmp_path):
        app_mod = _load_api_app(monkeypatch, tmp_path)
        from fastapi.testclient import TestClient

        tc = TestClient(app_mod.app)
        admin_headers = _login_headers(tc, "admin", "AdminPass123!")
        admin_id = tc.get("/auth/me", headers=admin_headers).json()["user"]["id"]

        # Create analyst and viewer
        r_analyst = tc.post(
            "/auth/users",
            json={"username": "analyst1", "password": "AnalystPass123!", "role": "analyst", "full_name": "Ana"},
            headers=admin_headers,
        )
        assert r_analyst.status_code == 201
        analyst_id = r_analyst.json()["user"]["id"]

        # Duplicate username returns 409
        assert tc.post(
            "/auth/users",
            json={"username": "analyst1", "password": "AnalystPass123!", "role": "viewer"},
            headers=admin_headers,
        ).status_code == 409

        # Self-protection & last-admin guardrails return 400
        assert tc.patch(f"/auth/users/{admin_id}", json={"is_active": False}, headers=admin_headers).status_code == 400
        assert tc.patch(f"/auth/users/{admin_id}", json={"role": "viewer"}, headers=admin_headers).status_code == 400
        assert tc.delete(f"/auth/users/{admin_id}", headers=admin_headers).status_code == 400

        # Non-admin cannot access user management
        analyst_headers = _login_headers(tc, "analyst1", "AnalystPass123!")
        assert tc.get("/auth/users", headers=analyst_headers).status_code == 403

        # Disabling analyst revokes existing token immediately & blocks login with 403
        assert tc.patch(f"/auth/users/{analyst_id}", json={"is_active": False}, headers=admin_headers).status_code == 200
        assert tc.get("/auth/me", headers=analyst_headers).status_code == 401
        assert tc.post("/auth/login", json={"username": "analyst1", "password": "AnalystPass123!"}).status_code == 403

        # Admin can delete non-self user
        assert tc.delete(f"/auth/users/{analyst_id}", headers=admin_headers).status_code == 200
        assert tc.delete(f"/auth/users/{analyst_id}", headers=admin_headers).status_code == 404

    def test_role_rbac_and_viewer_sql_and_chat_isolation(self, monkeypatch, tmp_path):
        app_mod = _load_api_app(monkeypatch, tmp_path)
        from fastapi.testclient import TestClient

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.description = [("value",)]
        mock_cursor.fetchall.return_value = [(10,)]
        mock_conn.cursor.return_value = mock_cursor

        with patch("trino.dbapi.connect", return_value=mock_conn):
            tc = TestClient(app_mod.app)
            admin_headers = _login_headers(tc, "admin", "AdminPass123!")

            tc.post(
                "/auth/users",
                json={"username": "analyst1", "password": "AnalystPass123!", "role": "analyst"},
                headers=admin_headers,
            )
            tc.post(
                "/auth/users",
                json={"username": "viewer1", "password": "ViewerPass123!", "role": "viewer"},
                headers=admin_headers,
            )
            tc.post(
                "/auth/users",
                json={"username": "viewer2", "password": "ViewerPass123!", "role": "viewer"},
                headers=admin_headers,
            )

            analyst_headers = _login_headers(tc, "analyst1", "AnalystPass123!")
            viewer1_headers = _login_headers(tc, "viewer1", "ViewerPass123!")
            viewer2_headers = _login_headers(tc, "viewer2", "ViewerPass123!")

            # SQL Workbench access
            assert tc.post("/sql/execute", json={"sql": "SELECT 1", "limit": 5}, headers=analyst_headers).status_code == 200
            assert tc.post("/sql/execute", json={"sql": "SELECT 1", "limit": 5}, headers=viewer1_headers).status_code == 403

            # Dashboard & chat suggestions allowed for viewer
            assert tc.get("/dashboard/filters", headers=viewer1_headers).status_code == 200
            assert tc.get("/chat/suggestions", headers=viewer1_headers).status_code == 200

            # Gold-only SQL sandbox for viewer chatbot queries
            from core.database import check_gold_only_query, execute_raw_query, gold_only_query_scope

            assert check_gold_only_query(
                "SELECT f.order_id FROM lakehouse.gold.fact_orders f "
                "JOIN lakehouse.gold.dim_customer c ON f.customer_sk = c.customer_sk"
            )[0] is True
            assert check_gold_only_query("SELECT * FROM lakehouse.silver.olist_orders")[0] is False
            assert check_gold_only_query("SELECT * FROM bronze.olist_orders")[0] is False
            assert check_gold_only_query("SELECT * FROM lakehouse.monitoring.pipeline_metrics")[0] is False

            with gold_only_query_scope(True):
                with pytest.raises(ValueError, match="viewer"):
                    execute_raw_query("SELECT * FROM lakehouse.bronze.olist_orders", validate=False)
                res = execute_raw_query("SELECT f.order_id FROM lakehouse.gold.fact_orders f", validate=False)
                assert res["count"] == 1

            # Per-user chat history isolation
            fake_bot = MagicMock()
            fake_histories = {}

            def fake_chat(msg, conv_id):
                fake_histories.setdefault(conv_id, []).append({"role": "user", "content": msg})
                return f"ok:{conv_id}", []

            fake_bot.chat.side_effect = fake_chat
            fake_bot.get_history.side_effect = lambda cid: fake_histories.get(cid, [])
            fake_bot.reset.side_effect = lambda cid: fake_histories.pop(cid, None)

            with patch.object(app_mod, "get_chatbot", return_value=fake_bot):
                r1 = tc.post("/chat", json={"message": "hello", "conversation_id": "shared"}, headers=viewer1_headers)
                assert r1.status_code == 200
                assert r1.json()["conversation_id"] == "shared"

                h1 = tc.get("/chat/history?conversation_id=shared", headers=viewer1_headers).json()["history"]
                h2 = tc.get("/chat/history?conversation_id=shared", headers=viewer2_headers).json()["history"]
                assert len(h1) == 1
                assert h2 == []

                # Viewer 2 resetting "shared" must not wipe Viewer 1's thread
                tc.post("/chat/reset", json={"conversation_id": "shared"}, headers=viewer2_headers)
                assert len(tc.get("/chat/history?conversation_id=shared", headers=viewer1_headers).json()["history"]) == 1


class TestCatalogApiRbac:
    def test_catalog_api_enforces_jwt_and_layer_rbac(self, monkeypatch, tmp_path):
        # Mint tokens using api.core.security
        api_mod = _load_api_app(monkeypatch, tmp_path, jwt_secret=TEST_SECRET, api_key="cat-gw")
        from core.security import create_access_token

        viewer_token, _ = create_access_token(
            {"id": 2, "username": "viewer1", "role": "viewer", "token_version": 1},
            secret=TEST_SECRET,
        )
        analyst_token, _ = create_access_token(
            {"id": 3, "username": "analyst1", "role": "analyst", "token_version": 1},
            secret=TEST_SECRET,
        )

        cat_app = _load_catalog_app(monkeypatch, jwt_secret=TEST_SECRET, api_key="cat-gw")
        from fastapi.testclient import TestClient

        tc = TestClient(cat_app)
        gw = {"X-API-Key": "cat-gw"}
        viewer_headers = {**gw, "Authorization": f"Bearer {viewer_token}"}
        analyst_headers = {**gw, "Authorization": f"Bearer {analyst_token}"}

        # Health open; valid X-API-Key without JWT fails 401
        assert tc.get("/health").status_code == 200
        assert tc.get("/tables", headers=gw).status_code == 401

        # Viewer sees only gold tables, search results, stats, and lineage
        tbl_res = tc.get("/tables", headers=viewer_headers)
        assert tbl_res.status_code == 200
        assert [t["layer"] for t in tbl_res.json()["tables"]] == ["gold"]

        assert tc.get("/tables?layer=bronze", headers=viewer_headers).status_code == 403
        assert tc.get("/tables/bronze/olist_orders", headers=viewer_headers).status_code == 403
        assert tc.get("/tables/silver/olist_orders/snapshots", headers=viewer_headers).status_code == 403
        assert tc.get("/tables/gold/fact_orders", headers=viewer_headers).status_code == 200

        search_res = tc.get("/search?q=orders", headers=viewer_headers)
        assert search_res.status_code == 200
        assert [r["layer"] for r in search_res.json()["results"]] == ["gold"]

        stats_res = tc.get("/stats", headers=viewer_headers).json()
        assert stats_res["total_tables"] == 1
        assert stats_res["layers"] == {"gold": 1}

        lin_res = tc.get("/lineage", headers=viewer_headers).json()
        assert [n["layer"] for n in lin_res["nodes"]] == ["gold"]
        assert tc.get("/lineage/olist_orders", headers=viewer_headers).status_code == 403
        assert tc.get("/lineage/fact_orders", headers=viewer_headers).status_code == 200

        # Cache invalidation blocked for viewer, allowed for analyst
        assert tc.post(
            "/cache/invalidate",
            headers={**viewer_headers, "X-Requested-With": "catalog-portal"},
        ).status_code == 403
        assert tc.post(
            "/cache/invalidate",
            headers={**analyst_headers, "X-Requested-With": "catalog-portal"},
        ).status_code == 200

        # Analyst sees all layers
        analyst_tbls = tc.get("/tables", headers=analyst_headers).json()["tables"]
        assert {t["layer"] for t in analyst_tbls} == {"bronze", "silver", "gold"}

        # Ensure api_mod reference stayed valid
        assert api_mod is not None
        assert time.time() > 0


class TestPortalFrontendImports:
    @staticmethod
    def _resolve_relative_module(from_file: Path, rel_spec: str) -> Path | None:
        base = (from_file.parent / rel_spec).resolve()
        candidates = [
            base,
            base.with_suffix(".js"),
            base.with_suffix(".jsx"),
            base.with_suffix(".css"),
            base / "index.js",
            base / "index.jsx",
        ]
        for cand in candidates:
            if cand.is_file():
                return cand
        return None

    @staticmethod
    def _exported_names(target_file: Path) -> set[str]:
        text = target_file.read_text(encoding="utf-8")
        names = set(re.findall(r"export\s+(?:async\s+)?function\s+([A-Za-z_$][A-Za-z0-9_$]*)", text))
        names |= set(re.findall(r"export\s+(?:const|let|var|class)\s+([A-Za-z_$][A-Za-z0-9_$]*)", text))
        for block in re.findall(r"export\s*\{([^}]+)\}", text):
            for part in block.split(","):
                item = part.strip()
                if not item:
                    continue
                if " as " in item:
                    item = item.split(" as ", 1)[1].strip()
                names.add(item)
        return names

    def test_all_portal_relative_imports_and_named_exports_resolve(self):
        src_files = sorted(list(PORTAL_SRC_DIR.rglob("*.js")) + list(PORTAL_SRC_DIR.rglob("*.jsx")))
        assert src_files

        import_re = re.compile(
            r"import\s+(?:([A-Za-z_$][A-Za-z0-9_$]*)\s*,?\s*)?(?:\{([^}]+)\}\s*)?(?:from\s+)?['\"](\.[^'\"]+)['\"]",
            re.MULTILINE,
        )

        for file_path in src_files:
            content = file_path.read_text(encoding="utf-8")
            for match in import_re.finditer(content):
                named_block = match.group(2)
                rel_spec = match.group(3)
                target = self._resolve_relative_module(file_path, rel_spec)
                assert target is not None, f"Broken import '{rel_spec}' in {file_path.relative_to(REPO_ROOT)}"

                if named_block and target.suffix in (".js", ".jsx"):
                    available = self._exported_names(target)
                    for item in named_block.split(","):
                        token = item.strip()
                        if not token:
                            continue
                        orig = token.split(" as ", 1)[0].strip()
                        assert orig in available, (
                            f"Missing export '{orig}' in {target.relative_to(REPO_ROOT)} "
                            f"(imported by {file_path.relative_to(REPO_ROOT)})"
                        )
