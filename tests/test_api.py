"""Tests for the FastAPI SQL / Chatbot API (api/app.py).

These tests mock Trino and heavy LLM deps (langgraph/langchain) so they run
without containers.
"""

import os
import sys
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

fastapi = pytest.importorskip("fastapi", reason="fastapi not installed")

API_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, "api"))


def _stub_module(name: str) -> ModuleType:
    mod = ModuleType(name)
    sys.modules[name] = mod
    return mod


def _ensure_stubs():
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


def _load_api_app(monkeypatch, *, api_key=""):
    monkeypatch.delenv("API_KEY", raising=False)
    if api_key:
        monkeypatch.setenv("API_KEY", api_key)
    monkeypatch.delenv("MIMO_API_KEY", raising=False)

    # Put API_DIR first on sys.path and clear conflicting modules
    sys.path[:] = [p for p in sys.path if p != API_DIR]
    sys.path.insert(0, API_DIR)

    _ensure_stubs()

    for mod_name in list(sys.modules):
        if mod_name in ("app", "config", "core") or mod_name.startswith("core.") or mod_name.startswith("config."):
            sys.modules.pop(mod_name, None)

    import app as app_mod  # noqa: E402

    return app_mod


@pytest.fixture()
def client(monkeypatch):
    app_mod = _load_api_app(monkeypatch)
    from fastapi.testclient import TestClient

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.description = [("id",), ("name",)]
    mock_cursor.fetchall.return_value = [(1, "a"), (2, "b")]
    mock_conn.cursor.return_value = mock_cursor

    with patch("trino.dbapi.connect", return_value=mock_conn):
        yield TestClient(app_mod.app)


@pytest.fixture()
def authed_client(monkeypatch):
    app_mod = _load_api_app(monkeypatch, api_key="secret123")
    from fastapi.testclient import TestClient

    yield TestClient(app_mod.app)


class TestSqlExecute:
    def test_execute_returns_result(self, client):
        resp = client.post("/sql/execute", json={"sql": "SELECT 1", "limit": 10})
        assert resp.status_code == 200
        body = resp.json()
        assert body["data"] == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
        assert "execution_time_ms" in body

    def test_execute_rejects_empty_sql(self, client):
        resp = client.post("/sql/execute", json={"sql": "", "limit": 10})
        assert resp.status_code in (400, 422)


class TestDynamicApi:
    def test_missing_sql_file_returns_404(self, client):
        resp = client.get("/api/v1/does_not_exist")
        assert resp.status_code == 404

    def test_list_apis(self, client):
        resp = client.get("/apis")
        assert resp.status_code == 200
        body = resp.json()
        assert "sql_files" in body


class TestChat:
    def test_chat_suggestions(self, client):
        resp = client.get("/chat/suggestions")
        assert resp.status_code == 200
        body = resp.json()
        assert "suggestions" in body
        assert len(body["suggestions"]) > 0


class TestApiKeyAuth:
    def test_open_access_when_no_key_configured(self, client):
        resp = client.get("/apis")
        assert resp.status_code == 200

    def test_blocked_when_key_configured_but_missing(self, authed_client):
        resp = authed_client.get("/apis")
        assert resp.status_code == 401

    def test_accepted_when_correct_key_provided(self, authed_client):
        resp = authed_client.get("/apis", headers={"X-API-Key": "secret123"})
        assert resp.status_code == 200
