"""Catalog API — unified metadata, lineage, and search for the lakehouse portal."""

import hmac
import logging
import os

from typing import Any, Dict

from fastapi import Depends, FastAPI, Header, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import APIKeyHeader

from core import iceberg
from core.auth import (
    allowed_layers_for_role,
    ensure_layer_allowed,
    get_current_user,
    require_roles,
)
from core.metadata import store
from core.lineage import lineage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

API_KEY = os.getenv("API_KEY", "")
_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def verify_api_key(api_key: str = Depends(_api_key_header)):
    """Validate X-API-Key when API_KEY is set; skip when empty (dev mode)."""
    if API_KEY and not hmac.compare_digest(api_key or "", API_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


app = FastAPI(
    title="Lakehouse Catalog API",
    description="Metadata catalog, lineage, and search for the lakehouse portal",
    version="1.0.0",
)

# The portal reaches this API through its nginx proxy (same origin); CORS only matters for
# direct access, so allow just the configured origins (comma-separated), no credentials.
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "http://localhost:3002,http://localhost:5173").split(",") if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Tables / Catalog
# ---------------------------------------------------------------------------

@app.get("/tables", dependencies=[Depends(verify_api_key)])
def list_tables(
    layer: str = Query(None, description="Filter by layer: bronze, silver, gold"),
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """List all tables, optionally filtered by layer and scoped by user role."""
    if layer is not None and layer != "":
        ensure_layer_allowed(current_user, layer)
    allowed_layers = allowed_layers_for_role(current_user["role"])
    tables = [t for t in store.all_tables(layer=layer) if t.get("layer") in allowed_layers]
    # Return lightweight summaries (no full column list)
    return {
        "tables": [
            {
                "name": t["name"],
                "layer": t["layer"],
                "description": t["description"],
                "column_count": t["column_count"],
                "row_count": t["row_count"],
                "dq_score": t["dq_score"],
                "path": t["path"],
            }
            for t in tables
        ],
        "count": len(tables),
    }


@app.get("/tables/{layer}/{table}", dependencies=[Depends(verify_api_key)])
def get_table(
    layer: str,
    table: str,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Full table detail: columns, descriptions, FK relationships, DQ, and keys."""
    ensure_layer_allowed(current_user, layer)
    info = store.get_table(layer, table)
    if not info:
        raise HTTPException(status_code=404, detail=f"Table {layer}/{table} not found")
    return info


@app.get("/tables/{layer}/{table}/sample", dependencies=[Depends(verify_api_key)])
def get_sample(
    layer: str,
    table: str,
    limit: int = Query(10, ge=1, le=50),
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Fetch sample rows from a silver or gold table."""
    ensure_layer_allowed(current_user, layer)
    info = store.get_table(layer, table)
    if not info:
        raise HTTPException(status_code=404, detail=f"Table {layer}/{table} not found")
    try:
        return store.sample(layer, table, limit)
    except Exception as e:
        logger.warning("Sample query for %s/%s failed: %s", layer, table, e)
        raise HTTPException(status_code=502, detail="Sample query failed.")


# ---------------------------------------------------------------------------
# Iceberg metadata (PyIceberg → Polaris): snapshots, snapshot log, format properties
# ---------------------------------------------------------------------------

def _iceberg(fetch, layer: str, table: str, *args):
    if not store.get_table(layer, table):
        raise HTTPException(status_code=404, detail=f"Table {layer}/{table} not found")
    try:
        return fetch(layer, table, *args)
    except iceberg.NoSuchTableError:
        raise HTTPException(status_code=404, detail=f"Table {layer}/{table} has not been written yet")
    except Exception as e:
        logger.warning("Iceberg metadata for %s/%s failed: %s", layer, table, e)
        raise HTTPException(status_code=502, detail="Iceberg catalog request failed.")


@app.get("/tables/{layer}/{table}/snapshots", dependencies=[Depends(verify_api_key)])
def get_snapshots(
    layer: str,
    table: str,
    limit: int = Query(50, ge=1, le=500),
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Iceberg snapshots, newest first: operation and added / deleted / total record counts."""
    ensure_layer_allowed(current_user, layer)
    snaps = _iceberg(iceberg.snapshots, layer, table, limit)
    return {"table": iceberg.identifier(layer, table), "snapshots": snaps, "count": len(snaps)}


@app.get("/tables/{layer}/{table}/history", dependencies=[Depends(verify_api_key)])
def get_history(
    layer: str,
    table: str,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Iceberg snapshot log: which snapshot was current when (time-travel targets)."""
    ensure_layer_allowed(current_user, layer)
    return {"table": iceberg.identifier(layer, table), "history": _iceberg(iceberg.history, layer, table)}


@app.get("/tables/{layer}/{table}/properties", dependencies=[Depends(verify_api_key)])
def get_properties(
    layer: str,
    table: str,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Iceberg format metadata: location, current snapshot, partition spec, sort order, table properties."""
    ensure_layer_allowed(current_user, layer)
    return _iceberg(iceberg.table_properties, layer, table)


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------

@app.get("/search", dependencies=[Depends(verify_api_key)])
def search_tables(
    q: str = Query(..., min_length=1, description="Search query"),
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Search tables, columns, and descriptions within permitted layers."""
    allowed_layers = allowed_layers_for_role(current_user["role"])
    results = [r for r in store.search(q) if r.get("layer") in allowed_layers]
    return {"results": results, "query": q}


# ---------------------------------------------------------------------------
# Lineage
# ---------------------------------------------------------------------------

@app.get("/lineage", dependencies=[Depends(verify_api_key)])
def get_lineage(current_user: Dict[str, Any] = Depends(get_current_user)):
    """Full lineage graph (scoped to allowed layers for viewer)."""
    graph = lineage.full_graph()
    allowed_layers = allowed_layers_for_role(current_user["role"])
    if allowed_layers == {"gold"}:
        nodes = [n for n in graph.get("nodes", []) if n.get("layer") == "gold"]
        node_ids = {n["id"] for n in nodes}
        edges = [e for e in graph.get("edges", []) if e["source"] in node_ids and e["target"] in node_ids]
        return {"nodes": nodes, "edges": edges}
    return graph


@app.get("/lineage/{table}", dependencies=[Depends(verify_api_key)])
def get_table_lineage(table: str, current_user: Dict[str, Any] = Depends(get_current_user)):
    """Upstream/downstream lineage for one table (scoped to allowed layers for viewer)."""
    allowed_layers = allowed_layers_for_role(current_user["role"])
    if allowed_layers == {"gold"} and not store.get_table("gold", table):
        if store.get_table("bronze", table) or store.get_table("silver", table):
            raise HTTPException(
                status_code=403,
                detail=f"Role '{current_user['role']}' does not have access to lineage for '{table}'",
            )

    result = lineage.table_lineage(table)
    if not result["nodes"]:
        raise HTTPException(status_code=404, detail=f"No lineage found for table '{table}'")

    if allowed_layers == {"gold"}:
        nodes = [n for n in result.get("nodes", []) if n.get("layer") == "gold"]
        if not nodes:
            raise HTTPException(status_code=404, detail=f"No lineage found for table '{table}'")
        node_ids = {n["id"] for n in nodes}
        edges = [e for e in result.get("edges", []) if e["source"] in node_ids and e["target"] in node_ids]
        return {
            "nodes": nodes,
            "edges": edges,
            "upstream": [nid for nid in result.get("upstream", []) if nid in node_ids],
            "downstream": [nid for nid in result.get("downstream", []) if nid in node_ids],
            "focus": [nid for nid in result.get("focus", []) if nid in node_ids],
        }
    return result


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

@app.get("/stats", dependencies=[Depends(verify_api_key)])
def get_stats(current_user: Dict[str, Any] = Depends(get_current_user)):
    """Platform-level statistics (scoped to allowed layers)."""
    stats = dict(store.stats())
    allowed_layers = allowed_layers_for_role(current_user["role"])
    if allowed_layers == {"gold"}:
        layers = dict(stats.get("layers") or {})
        gold_count = int(layers.get("gold", 0))
        stats["layers"] = {"gold": gold_count}
        stats["total_tables"] = gold_count
    return stats


# ---------------------------------------------------------------------------
# Cache management
# ---------------------------------------------------------------------------

@app.post("/cache/invalidate", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst"))])
def invalidate_cache(x_requested_with: str = Header(None)):
    """Force refresh metadata and lineage caches.

    Requires a custom header: browsers then send a CORS preflight, which foreign origins fail,
    so a random web page cannot trigger rebuilds with a cross-site POST.
    """
    if x_requested_with != "catalog-portal":
        raise HTTPException(status_code=403, detail="Missing X-Requested-With header")
    store.invalidate()
    lineage.invalidate()
    iceberg.invalidate()
    return {"message": "Cache invalidated"}
