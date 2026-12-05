---
name: add-api-endpoint
description: Checklist for adding a new SQL template, FastAPI route (`api/`), or Catalog API endpoint (`catalog-api/`), and wiring it to the React portal.
---

## Option A: New dynamic SQL template (`/api/v1/<name>`)

1. Add `api/sql/<name>.sql`:
   - Read-only `SELECT` against `lakehouse.gold.*` (fully-qualified names; exclude `*_sk = -1` UNKNOWN rows when ranking/listing).
   - Give every computed column a clean alias (`AS total_revenue`) so dynamic filters (`?col=val`, `?col_gte=100`, `?col_like=x`) work via the outer subquery wrapper in `api/core/sql_query.py`.
2. If LakeBot should use it as a shortcut, add `<name>` to the template list in `api/core/chatbot.py` (`get_data` docstring + `SYSTEM_PROMPT`).
3. Verify: `curl.exe -s "http://localhost:8000/api/v1/<name>?limit=5"` (pass `-H "X-API-Key: <key>"` if `API_KEY` is set).

## Option B: New FastAPI or Catalog API route

1. Add the route in `api/app.py` or `catalog-api/app.py` with `dependencies=[Depends(verify_api_key)]` (only `/health` stays unauthenticated).
2. Enforce read-only safety (`is_safe_query` / `execute_raw_query` in `api/core/database.py`) and cap `limit <= 1000`.
3. If called from the Portal:
   - Add the client helper in `portal/src/api/index.js` (requests go through `/api/catalog/*` or `/api/chat/*`; nginx injects `X-API-Key` server-side — never put `API_KEY` in browser JS).
   - Rebuild the portal image: `docker compose --profile apps build portal; docker compose --profile apps up -d portal`.
4. Add unit tests in `tests/test_api.py` or `tests/test_catalog_api.py`.
5. Run `python -m pytest tests/test_api.py tests/test_catalog_api.py -q` and the `verify` skill.
