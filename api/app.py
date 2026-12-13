from collections import defaultdict, deque
from contextlib import asynccontextmanager
import hmac
import logging
import os
import threading
from datetime import datetime
from typing import Any, Dict, List, Optional
import time
from fastapi import FastAPI, Query, HTTPException, Request, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from core import (
    auth_store,
    execute_sql_with_filters,
    get_sql_schema,
    execute_raw_query,
    get_dashboard_filters,
    get_olist_dashboard,
    get_clickstream_dashboard,
)
from core.chatbot import get_chatbot
from core.database import gold_only_query_scope
from core.security import (
    TokenError,
    create_access_token,
    decode_access_token,
    is_auth_enabled,
    permissions_for_role,
)
from config import get_available_sql_files, validate_sql_file_exists

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# API key authentication & JWT user RBAC
# ---------------------------------------------------------------------------

API_KEY = os.getenv("API_KEY", "")
_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)
_bearer_scheme = HTTPBearer(auto_error=False)

_LOGIN_WINDOW_SEC = 60
_LOGIN_MAX_ATTEMPTS = 10
_login_attempts: Dict[str, deque] = defaultdict(deque)
_login_lock = threading.Lock()


async def verify_api_key(api_key: str = Depends(_api_key_header)):
    """Validate the API key when API_KEY is set; skip when it is empty (dev mode)."""
    if API_KEY and not hmac.compare_digest(api_key or "", API_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


async def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer_scheme),
) -> Dict[str, Any]:
    """Authenticate portal user from Bearer JWT; returns synthetic dev admin when auth is disabled."""
    if not is_auth_enabled():
        return {
            "id": 0,
            "username": "dev",
            "full_name": "Developer Mode",
            "email": "",
            "role": "admin",
            "is_active": True,
            "token_version": 1,
            "permissions": permissions_for_role("admin"),
        }

    if not credentials or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise HTTPException(
            status_code=401,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        claims = decode_access_token(credentials.credentials)
        user_id = int(claims["sub"])
    except (TokenError, ValueError, KeyError) as exc:
        raise HTTPException(
            status_code=401,
            detail=str(exc) or "Invalid authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    user = auth_store.get_user_by_id(user_id)
    if not user or not user["is_active"] or user["token_version"] != claims.get("ver"):
        raise HTTPException(
            status_code=401,
            detail="Session expired or revoked",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return user


def require_roles(*roles: str):
    """FastAPI dependency factory enforcing membership in allowed portal roles."""
    allowed = set(roles)

    async def _checker(current_user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
        if current_user["role"] not in allowed:
            raise HTTPException(
                status_code=403,
                detail=f"Role '{current_user['role']}' is not authorized for this action",
            )
        return current_user

    return _checker


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    if forwarded:
        return forwarded
    return request.client.host if request.client else "unknown"


def _check_login_rate_limit(ip: str) -> None:
    now = time.monotonic()
    with _login_lock:
        attempts = _login_attempts[ip]
        while attempts and now - attempts[0] > _LOGIN_WINDOW_SEC:
            attempts.popleft()
        if len(attempts) >= _LOGIN_MAX_ATTEMPTS:
            raise HTTPException(
                status_code=429,
                detail="Too many failed login attempts. Please wait a minute and try again.",
            )


def _record_failed_login(ip: str) -> None:
    now = time.monotonic()
    with _login_lock:
        attempts = _login_attempts[ip]
        while attempts and now - attempts[0] > _LOGIN_WINDOW_SEC:
            attempts.popleft()
        attempts.append(now)


def _clear_login_failures(ip: str) -> None:
    with _login_lock:
        _login_attempts.pop(ip, None)


# ---------------------------------------------------------------------------
# App & CORS
# ---------------------------------------------------------------------------

CORS_ORIGINS = [
    o.strip()
    for o in os.getenv("API_CORS_ORIGINS", "http://localhost:3002,http://localhost:5173").split(",")
    if o.strip()
]


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if is_auth_enabled():
        try:
            auth_store.ensure_initialized()
        except Exception as exc:
            logger.warning("Auth store initialization deferred: %s", exc)
    yield


app = FastAPI(
    title="Trino SQL API",
    description="API for SQL queries on Trino with MiMo AI Chatbot",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-API-Key", "Authorization"],
)


@app.get("/health")
async def health():
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Portal Authentication & Admin User Management
# ---------------------------------------------------------------------------


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


class ChangePasswordRequest(BaseModel):
    current_password: str = Field(min_length=1, max_length=128)
    new_password: str = Field(min_length=8, max_length=128)


class CreateUserRequest(BaseModel):
    username: str = Field(min_length=3, max_length=64)
    password: str = Field(min_length=8, max_length=128)
    role: str = Field(default="viewer")
    full_name: str = Field(default="", max_length=128)
    email: str = Field(default="", max_length=255)
    is_active: bool = True


class UpdateUserRequest(BaseModel):
    full_name: Optional[str] = Field(default=None, max_length=128)
    email: Optional[str] = Field(default=None, max_length=255)
    role: Optional[str] = None
    is_active: Optional[bool] = None
    password: Optional[str] = Field(default=None, max_length=128)


@app.get("/auth/status", dependencies=[Depends(verify_api_key)])
async def auth_status():
    return {"auth_enabled": is_auth_enabled()}


@app.post("/auth/login", dependencies=[Depends(verify_api_key)])
def auth_login(payload: LoginRequest, request: Request):
    if not is_auth_enabled():
        raise HTTPException(
            status_code=503,
            detail="Portal authentication is not enabled (PORTAL_JWT_SECRET is unset).",
        )
    ip = _client_ip(request)
    _check_login_rate_limit(ip)

    try:
        user = auth_store.authenticate(payload.username, payload.password)
    except auth_store.InvalidCredentialsError as exc:
        _record_failed_login(ip)
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except auth_store.AccountDisabledError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc

    _clear_login_failures(ip)
    token, expires_in = create_access_token(user)
    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in": expires_in,
        "user": user,
    }


@app.get("/auth/me", dependencies=[Depends(verify_api_key)])
async def auth_me(current_user: Dict[str, Any] = Depends(get_current_user)):
    return {"auth_enabled": is_auth_enabled(), "user": current_user}


@app.post("/auth/change-password", dependencies=[Depends(verify_api_key)])
def auth_change_password(
    payload: ChangePasswordRequest,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    if not is_auth_enabled() or current_user["id"] == 0:
        raise HTTPException(status_code=400, detail="Password changes require authentication to be enabled.")
    try:
        updated = auth_store.change_own_password(
            current_user["id"],
            current_password=payload.current_password,
            new_password=payload.new_password,
        )
    except auth_store.InvalidCredentialsError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    token, expires_in = create_access_token(updated)
    return {
        "message": "Password updated successfully",
        "access_token": token,
        "token_type": "bearer",
        "expires_in": expires_in,
        "user": updated,
    }


@app.get("/auth/users", dependencies=[Depends(verify_api_key)])
def auth_list_users(_admin: Dict[str, Any] = Depends(require_roles("admin"))):
    users = auth_store.list_users()
    return {"users": users, "count": len(users)}


@app.post("/auth/users", status_code=201, dependencies=[Depends(verify_api_key)])
def auth_create_user(
    payload: CreateUserRequest,
    _admin: Dict[str, Any] = Depends(require_roles("admin")),
):
    try:
        user = auth_store.create_user(
            username=payload.username,
            password=payload.password,
            role=payload.role,
            full_name=payload.full_name,
            email=payload.email,
            is_active=payload.is_active,
        )
    except auth_store.DuplicateUserError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"user": user}


@app.patch("/auth/users/{user_id}", dependencies=[Depends(verify_api_key)])
def auth_update_user(
    user_id: int,
    payload: UpdateUserRequest,
    admin: Dict[str, Any] = Depends(require_roles("admin")),
):
    try:
        user = auth_store.update_user(
            user_id,
            actor_id=admin["id"],
            full_name=payload.full_name,
            email=payload.email,
            role=payload.role,
            is_active=payload.is_active,
            password=payload.password,
        )
    except auth_store.UserNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (auth_store.AdminConstraintError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"user": user}


@app.delete("/auth/users/{user_id}", dependencies=[Depends(verify_api_key)])
def auth_delete_user(
    user_id: int,
    admin: Dict[str, Any] = Depends(require_roles("admin")),
):
    try:
        auth_store.delete_user(user_id, actor_id=admin["id"])
    except auth_store.UserNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except auth_store.AdminConstraintError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"message": "User deleted", "id": user_id}

class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=4000)
    conversation_id: str = Field(default="default", min_length=1, max_length=128)

class QueryResult(BaseModel):
    """One query the chatbot ran: what the UI needs to render SQL, table and chart."""
    sql: str
    columns: List[str]
    rows: List[Dict[str, Any]]
    row_count: int
    truncated: bool = False
    execution_ms: Optional[int] = None
    chart: Optional[Dict[str, Any]] = None

class ChatResponse(BaseModel):
    response: str
    queries: List[QueryResult] = []
    timestamp: str
    conversation_id: str

class ChatSessionRequest(BaseModel):
    conversation_id: str = Field(default="default", min_length=1, max_length=128)

# SQL Editor endpoints
class SqlExecuteRequest(BaseModel):
    sql: str = Field(min_length=1, max_length=10000)
    limit: int = Field(default=100, ge=1, le=1000)

@app.post("/sql/execute", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst"))])
def execute_sql_direct(request: SqlExecuteRequest):
    """Execute raw SQL on Trino (SELECT only)."""
    try:
        start = time.time()
        result = execute_raw_query(request.sql, request.limit)
        result["execution_time_ms"] = round((time.time() - start) * 1000)
        return result
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception:
        logger.exception("SQL execution failed")
        raise HTTPException(status_code=500, detail="Query execution failed.")


# Gold-layer BI Dashboard endpoints
@app.get("/dashboard/filters", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
def dashboard_filters():
    """Return available Gold-layer dimension filter options and date bounds."""
    try:
        return get_dashboard_filters()
    except Exception:
        logger.exception("Dashboard filters query failed")
        raise HTTPException(
            status_code=503,
            detail="Gold layer tables are unavailable. Run lakehouse_etl_pipeline first.",
        )


@app.get("/dashboard/olist", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
def dashboard_olist(
    date_from: Optional[str] = Query(None, description="Start date YYYY-MM-DD"),
    date_to: Optional[str] = Query(None, description="End date YYYY-MM-DD"),
    region: Optional[str] = Query(None, description="Customer region"),
    category: Optional[str] = Query(None, description="English product category"),
    status_category: Optional[str] = Query(None, description="Order status category"),
):
    """Aggregate Olist Marketplace star-schema metrics from lakehouse.gold.*."""
    try:
        start = time.time()
        payload = get_olist_dashboard(
            date_from=date_from,
            date_to=date_to,
            region=region,
            category=category,
            status_category=status_category,
        )
        payload["execution_time_ms"] = round((time.time() - start) * 1000)
        return payload
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception:
        logger.exception("Olist dashboard query failed")
        raise HTTPException(
            status_code=503,
            detail="Failed to query Olist Gold models. Ensure Trino is up and dbt Gold tables are built.",
        )


@app.get("/dashboard/clickstream", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
def dashboard_clickstream(
    date_from: Optional[str] = Query(None, description="Start date YYYY-MM-DD"),
    date_to: Optional[str] = Query(None, description="End date YYYY-MM-DD"),
    country: Optional[str] = Query(None, description="Customer country"),
    device: Optional[str] = Query(None, description="Device type"),
    traffic_source: Optional[str] = Query(None, description="Traffic source"),
):
    """Aggregate Clickstream Storefront star-schema metrics from lakehouse.gold.*."""
    try:
        start = time.time()
        payload = get_clickstream_dashboard(
            date_from=date_from,
            date_to=date_to,
            country=country,
            device=device,
            traffic_source=traffic_source,
        )
        payload["execution_time_ms"] = round((time.time() - start) * 1000)
        return payload
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception:
        logger.exception("Clickstream dashboard query failed")
        raise HTTPException(
            status_code=503,
            detail="Failed to query Clickstream Gold models. Ensure Trino is up and dbt Gold tables are built.",
        )



# Dynamic endpoint
@app.get("/api/v1/{sql_file_name}", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
def get_data_universal(
    sql_file_name: str,
    request: Request,
    limit: int = Query(50, ge=1, le=1000, description="Limit results")
):

    if not validate_sql_file_exists(sql_file_name):
        raise HTTPException(status_code=404, detail=f"SQL file {sql_file_name} not found")

    # Get all query parameters as filters
    query_params = dict(request.query_params)
    query_params.pop('limit', None)

    data = execute_sql_with_filters(sql_file_name, query_params, limit)

    return {
        "count": len(data),
        "data": data,
        "sql_file": sql_file_name,
        "filters": query_params,
        "timestamp": datetime.now().isoformat()
    }

# Get schema information
@app.get("/api/v1/{sql_file_name}/schema", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
def get_schema_endpoint(sql_file_name: str):

    if not validate_sql_file_exists(sql_file_name):
        raise HTTPException(status_code=404, detail=f"SQL file {sql_file_name} not found")

    return get_sql_schema(sql_file_name)

@app.get("/apis", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
def list_apis():
    return {
        "endpoint": "/api/v1/{sql_file_name}",
        "sql_files": get_available_sql_files(),

        "filter_syntax": {
            "exact_match": "?column_name=value",
            "greater_than_equal": "?column_name_gte=value or ?column_name_from=value",
            "less_than_equal": "?column_name_lte=value or ?column_name_to=value",
            "greater_than": "?column_name_gt=value",
            "less_than": "?column_name_lt=value",
            "like_search": "?column_name_like=search_term",
            "in_list": "?column_name_in=value1,value2,value3"
        },
        "schema_endpoint": "/api/v1/{sql_file_name}/schema"
    }

def _scoped_conversation_id(current_user: Dict[str, Any], conversation_id: str) -> str:
    if is_auth_enabled():
        return f"u:{current_user['id']}:{conversation_id}"
    return conversation_id


# Chatbot endpoints
@app.post("/chat", response_model=ChatResponse, dependencies=[Depends(verify_api_key)])
def chat_with_bot(
    request: ChatRequest,
    current_user: Dict[str, Any] = Depends(require_roles("admin", "analyst", "viewer")),
):
    internal_conv_id = _scoped_conversation_id(current_user, request.conversation_id)
    try:
        logger.info(f"Chat request received: {request.message[:50]}...")
        chatbot = get_chatbot()
        with gold_only_query_scope(current_user["role"] == "viewer"):
            response, queries = chatbot.chat(request.message, internal_conv_id)
        logger.info("Chat response generated successfully")
        return ChatResponse(
            response=response,
            queries=queries,
            timestamp=datetime.now().isoformat(),
            conversation_id=request.conversation_id,
        )
    except Exception as e:
        # Safety net: if even the chatbot fails to initialize, still return
        # a polite message rather than an HTTP 500 with a raw traceback.
        logger.error(f"Chatbot error: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())
        return ChatResponse(
            response=(
                "I'm sorry, I'm temporarily unavailable right now. 😔 "
                "Please try again in a moment — the system may still be starting up."
            ),
            timestamp=datetime.now().isoformat(),
            conversation_id=request.conversation_id,
        )


@app.post("/chat/reset", dependencies=[Depends(verify_api_key)])
def reset_chat(
    request: ChatSessionRequest = ChatSessionRequest(),
    current_user: Dict[str, Any] = Depends(require_roles("admin", "analyst", "viewer")),
):
    chatbot = get_chatbot()
    chatbot.reset(_scoped_conversation_id(current_user, request.conversation_id))
    return {
        "message": "Chat history cleared",
        "conversation_id": request.conversation_id,
        "timestamp": datetime.now().isoformat(),
    }


@app.get("/chat/history", dependencies=[Depends(verify_api_key)])
def get_chat_history(
    conversation_id: str = Query("default", min_length=1, max_length=128),
    current_user: Dict[str, Any] = Depends(require_roles("admin", "analyst", "viewer")),
):
    chatbot = get_chatbot()
    return {
        "history": chatbot.get_history(_scoped_conversation_id(current_user, conversation_id)),
        "conversation_id": conversation_id,
        "timestamp": datetime.now().isoformat()
    }


@app.get("/chat/suggestions", dependencies=[Depends(verify_api_key), Depends(require_roles("admin", "analyst", "viewer"))])
async def get_chat_suggestions():
    return {
        "suggestions": [
            "What's the total revenue?",
            "Show me the top 5 product categories by sales",
            "How many customers do we have?",
            "Show conversion funnel analysis",
            "Revenue breakdown by device type",
            "What's the average review score?",
        ],
        "timestamp": datetime.now().isoformat(),
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
