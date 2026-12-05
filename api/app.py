import hmac
import logging
import os
from datetime import datetime
from typing import Any, Dict, List, Optional
import time
from fastapi import FastAPI, Query, HTTPException, Request, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, Field

from core import (
    execute_sql_with_filters,
    get_sql_schema,
    execute_raw_query,
    get_dashboard_filters,
    get_olist_dashboard,
    get_clickstream_dashboard,
)
from core.chatbot import get_chatbot
from config import get_available_sql_files, validate_sql_file_exists

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# API key authentication (optional: set API_KEY env to enable)
# ---------------------------------------------------------------------------

API_KEY = os.getenv("API_KEY", "")
_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def verify_api_key(api_key: str = Depends(_api_key_header)):
    """Validate the API key when API_KEY is set; skip when it is empty (dev mode)."""
    if API_KEY and not hmac.compare_digest(api_key or "", API_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


# ---------------------------------------------------------------------------
# App & CORS
# ---------------------------------------------------------------------------

CORS_ORIGINS = [
    o.strip()
    for o in os.getenv("API_CORS_ORIGINS", "http://localhost:3002,http://localhost:5173").split(",")
    if o.strip()
]

app = FastAPI(
    title="Trino SQL API",
    description="API for SQL queries on Trino with MiMo AI Chatbot",
    version="2.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type", "X-API-Key"],
)


@app.get("/health")
async def health():
    return {"status": "ok"}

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

@app.post("/sql/execute", dependencies=[Depends(verify_api_key)])
async def execute_sql_direct(request: SqlExecuteRequest):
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
@app.get("/dashboard/filters", dependencies=[Depends(verify_api_key)])
async def dashboard_filters():
    """Return available Gold-layer dimension filter options and date bounds."""
    try:
        return get_dashboard_filters()
    except Exception:
        logger.exception("Dashboard filters query failed")
        raise HTTPException(
            status_code=503,
            detail="Gold layer tables are unavailable. Run lakehouse_etl_pipeline first.",
        )


@app.get("/dashboard/olist", dependencies=[Depends(verify_api_key)])
async def dashboard_olist(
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


@app.get("/dashboard/clickstream", dependencies=[Depends(verify_api_key)])
async def dashboard_clickstream(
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
@app.get("/api/v1/{sql_file_name}", dependencies=[Depends(verify_api_key)])
async def get_data_universal(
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
@app.get("/api/v1/{sql_file_name}/schema", dependencies=[Depends(verify_api_key)])
async def get_schema_endpoint(sql_file_name: str):

    if not validate_sql_file_exists(sql_file_name):
        raise HTTPException(status_code=404, detail=f"SQL file {sql_file_name} not found")

    return get_sql_schema(sql_file_name)

@app.get("/apis", dependencies=[Depends(verify_api_key)])
async def list_apis():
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

# Chatbot endpoints
@app.post("/chat", response_model=ChatResponse, dependencies=[Depends(verify_api_key)])
async def chat_with_bot(request: ChatRequest):
    try:
        logger.info(f"Chat request received: {request.message[:50]}...")
        chatbot = get_chatbot()
        response, queries = chatbot.chat(request.message, request.conversation_id)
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
async def reset_chat(request: ChatSessionRequest = ChatSessionRequest()):
    chatbot = get_chatbot()
    chatbot.reset(request.conversation_id)
    return {
        "message": "Chat history cleared",
        "conversation_id": request.conversation_id,
        "timestamp": datetime.now().isoformat(),
    }


@app.get("/chat/history", dependencies=[Depends(verify_api_key)])
async def get_chat_history(conversation_id: str = Query("default", min_length=1, max_length=128)):
    chatbot = get_chatbot()
    return {
        "history": chatbot.get_history(conversation_id),
        "conversation_id": conversation_id,
        "timestamp": datetime.now().isoformat()
    }


@app.get("/chat/suggestions", dependencies=[Depends(verify_api_key)])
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
