"""Gold-layer star-schema dashboard queries on Trino (lakehouse.gold.*).

Native analytical endpoints for the Lakehouse Portal covering both
Kimball star-schema domains in the Gold layer:
  1. Olist Marketplace: fact_orders, fact_reviews × dim_date, dim_customer, dim_product, dim_seller
  2. Clickstream Storefront: fact_click_orders, fact_sessions, fact_clickstream_events,
     fact_click_reviews × dim_date, dim_click_customer, dim_click_product, dim_device, dim_traffic_source
"""

from __future__ import annotations

import logging
import re
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Any, Dict, List, Optional

from .database import execute_query

logger = logging.getLogger(__name__)

GOLD_SCHEMA = "lakehouse.gold"
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MAX_FILTER_LEN = 120


def _clean_date(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None or not value.strip():
        return None
    text = value.strip()
    if not _ISO_DATE.fullmatch(text):
        raise ValueError(f"Invalid {field_name}: expected YYYY-MM-DD.")
    return text


def _clean_text(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None or not value.strip():
        return None
    text = value.strip()
    if len(text) > _MAX_FILTER_LEN or any(ch in text for ch in ("\x00", "\r", "\n", ";")):
        raise ValueError(f"Invalid {field_name} filter value.")
    return text


def _sql_quote(value: str) -> str:
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


def _normalize_value(val: Any) -> Any:
    if isinstance(val, Decimal):
        return float(val)
    return val


def _normalize_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [{k: _normalize_value(v) for k, v in row.items()} for row in rows]


def _run_named_queries(queries: Dict[str, str]) -> Dict[str, List[Dict[str, Any]]]:
    """Execute multiple independent Gold queries concurrently against Trino."""
    results: Dict[str, List[Dict[str, Any]]] = {}
    max_workers = min(len(queries), 6) or 1
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {name: pool.submit(execute_query, sql) for name, sql in queries.items()}
        for name, fut in futures.items():
            payload = fut.result()
            results[name] = _normalize_rows(payload.get("data", []))
    return results


def _where_sql(clauses: List[str]) -> str:
    return f"WHERE {' AND '.join(clauses)}" if clauses else ""


def get_dashboard_filters() -> Dict[str, Any]:
    """Return filter dropdown values and fact date bounds from Gold dimensions."""
    queries = {
        "date_bounds": (
            f"SELECT CAST(MIN(d.full_date) AS VARCHAR) AS min_date, "
            f"CAST(MAX(d.full_date) AS VARCHAR) AS max_date "
            f"FROM ("
            f"SELECT date_sk FROM {GOLD_SCHEMA}.fact_orders "
            f"UNION SELECT date_sk FROM {GOLD_SCHEMA}.fact_click_orders "
            f"UNION SELECT date_sk FROM {GOLD_SCHEMA}.fact_sessions"
            f") f "
            f"JOIN {GOLD_SCHEMA}.dim_date d ON f.date_sk = d.date_sk"
        ),
        "regions": (
            f"SELECT DISTINCT customer_region AS value "
            f"FROM {GOLD_SCHEMA}.dim_customer "
            f"WHERE customer_sk <> -1 AND customer_region IS NOT NULL "
            f"ORDER BY customer_region"
        ),
        "categories": (
            f"SELECT DISTINCT product_category_name_english AS value "
            f"FROM {GOLD_SCHEMA}.dim_product "
            f"WHERE product_sk <> -1 AND product_category_name_english IS NOT NULL "
            f"AND product_category_name_english <> 'UNKNOWN' "
            f"ORDER BY product_category_name_english"
        ),
        "statuses": (
            f"SELECT DISTINCT status_category AS value "
            f"FROM {GOLD_SCHEMA}.fact_orders "
            f"WHERE status_category IS NOT NULL "
            f"ORDER BY status_category"
        ),
        "countries": (
            f"SELECT DISTINCT country AS value "
            f"FROM {GOLD_SCHEMA}.dim_click_customer "
            f"WHERE customer_sk <> -1 AND country IS NOT NULL AND country <> 'UNKNOWN' "
            f"ORDER BY country"
        ),
        "devices": (
            f"SELECT DISTINCT device AS value "
            f"FROM {GOLD_SCHEMA}.dim_device "
            f"WHERE device_sk <> -1 AND device IS NOT NULL "
            f"ORDER BY device"
        ),
        "traffic_sources": (
            f"SELECT DISTINCT traffic_source AS value "
            f"FROM {GOLD_SCHEMA}.dim_traffic_source "
            f"WHERE source_sk <> -1 AND traffic_source IS NOT NULL "
            f"ORDER BY traffic_source"
        ),
    }

    raw = _run_named_queries(queries)
    bounds = raw["date_bounds"][0] if raw["date_bounds"] else {"min_date": None, "max_date": None}

    return {
        "date_bounds": {
            "min_date": bounds.get("min_date"),
            "max_date": bounds.get("max_date"),
        },
        "olist": {
            "regions": [r["value"] for r in raw["regions"]],
            "categories": [r["value"] for r in raw["categories"]],
            "statuses": [r["value"] for r in raw["statuses"]],
        },
        "clickstream": {
            "countries": [r["value"] for r in raw["countries"]],
            "devices": [r["value"] for r in raw["devices"]],
            "traffic_sources": [r["value"] for r in raw["traffic_sources"]],
        },
    }


def build_olist_queries(
    *,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    region: Optional[str] = None,
    category: Optional[str] = None,
    status_category: Optional[str] = None,
) -> Dict[str, str]:
    """Build SQL queries for the Olist Marketplace Gold star schema."""
    d_from = _clean_date(date_from, "date_from")
    d_to = _clean_date(date_to, "date_to")
    reg = _clean_text(region, "region")
    cat = _clean_text(category, "category")
    stat = _clean_text(status_category, "status_category")

    order_clauses: List[str] = []
    review_clauses: List[str] = []

    if d_from:
        order_clauses.append(f"d.full_date >= DATE {_sql_quote(d_from)}")
        review_clauses.append(f"d.full_date >= DATE {_sql_quote(d_from)}")
    if d_to:
        order_clauses.append(f"d.full_date <= DATE {_sql_quote(d_to)}")
        review_clauses.append(f"d.full_date <= DATE {_sql_quote(d_to)}")
    if reg:
        order_clauses.append(f"c.customer_region = {_sql_quote(reg)}")
        review_clauses.append(f"c.customer_region = {_sql_quote(reg)}")
    if cat:
        order_clauses.append(f"p.product_category_name_english = {_sql_quote(cat)}")
    if stat:
        order_clauses.append(f"f.status_category = {_sql_quote(stat)}")

    order_joins = (
        f"FROM {GOLD_SCHEMA}.fact_orders f "
        f"JOIN {GOLD_SCHEMA}.dim_date d ON f.date_sk = d.date_sk "
        f"JOIN {GOLD_SCHEMA}.dim_customer c ON f.customer_sk = c.customer_sk "
        f"JOIN {GOLD_SCHEMA}.dim_product p ON f.product_sk = p.product_sk "
        f"JOIN {GOLD_SCHEMA}.dim_seller s ON f.seller_sk = s.seller_sk"
    )
    order_where = _where_sql(order_clauses)

    # Filter reviews consistently when product/status filters are active
    review_order_filter = ""
    if cat or stat:
        sub_clauses = []
        if cat:
            sub_clauses.append(f"dp.product_category_name_english = {_sql_quote(cat)}")
        if stat:
            sub_clauses.append(f"fo.status_category = {_sql_quote(stat)}")
        review_order_filter = (
            f"r.order_id IN ("
            f"SELECT DISTINCT fo.order_id FROM {GOLD_SCHEMA}.fact_orders fo "
            f"JOIN {GOLD_SCHEMA}.dim_product dp ON fo.product_sk = dp.product_sk "
            f"WHERE {' AND '.join(sub_clauses)}"
            f")"
        )
        review_clauses.append(review_order_filter)

    review_joins = (
        f"FROM {GOLD_SCHEMA}.fact_reviews r "
        f"JOIN {GOLD_SCHEMA}.dim_date d ON r.date_sk = d.date_sk "
        f"JOIN {GOLD_SCHEMA}.dim_customer c ON r.customer_sk = c.customer_sk"
    )
    review_where = _where_sql(review_clauses)

    cat_review_clauses = list(review_clauses)
    cat_review_clauses.append("p.product_sk <> -1")
    if cat:
        cat_review_clauses.append(f"p.product_category_name_english = {_sql_quote(cat)}")
    cat_review_where = _where_sql(cat_review_clauses)

    return {
        "order_kpis": (
            f"SELECT "
            f"ROUND(COALESCE(CAST(SUM(f.total_item_value) AS DOUBLE), 0), 2) AS total_revenue, "
            f"ROUND(COALESCE(CAST(SUM(f.unit_price) AS DOUBLE), 0), 2) AS merchandise_value, "
            f"ROUND(COALESCE(CAST(SUM(f.freight_value) AS DOUBLE), 0), 2) AS freight_total, "
            f"COUNT(DISTINCT f.order_id) AS total_orders, "
            f"COUNT(*) AS items_sold, "
            f"COUNT(DISTINCT CASE WHEN f.customer_sk <> -1 THEN f.customer_sk END) AS unique_customers, "
            f"COUNT(DISTINCT CASE WHEN f.seller_sk <> -1 THEN f.seller_sk END) AS active_sellers, "
            f"ROUND(COALESCE(CAST(SUM(f.total_item_value) AS DOUBLE) / NULLIF(COUNT(DISTINCT f.order_id), 0), 0), 2) AS avg_order_value, "
            f"ROUND(COALESCE(AVG(CAST(f.actual_delivery_days AS DOUBLE)), 0), 1) AS avg_delivery_days, "
            f"ROUND(COALESCE(CAST(COUNT(DISTINCT CASE WHEN f.is_delivered_late THEN f.order_id END) AS DOUBLE) * 100.0 "
            f"/ NULLIF(COUNT(DISTINCT CASE WHEN f.is_delivered THEN f.order_id END), 0), 0), 2) AS late_delivery_pct "
            f"{order_joins} {order_where}"
        ),
        "review_kpis": (
            f"SELECT "
            f"COUNT(*) AS total_reviews, "
            f"ROUND(COALESCE(AVG(CAST(r.review_score AS DOUBLE)), 0), 2) AS avg_review_score, "
            f"ROUND(COALESCE(CAST(SUM(r.is_positive) AS DOUBLE) * 100.0 / NULLIF(COUNT(*), 0), 0), 2) AS positive_review_pct, "
            f"ROUND(COALESCE(AVG(CAST(r.review_response_time_hours AS DOUBLE)), 0), 1) AS avg_response_hours "
            f"{review_joins} {review_where}"
        ),
        "monthly_trend": (
            f"SELECT "
            f"d.year_month AS period, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE) / NULLIF(COUNT(DISTINCT f.order_id), 0), 2) AS avg_order_value "
            f"{order_joins} {order_where} "
            f"GROUP BY d.year_month "
            f"ORDER BY d.year_month"
        ),
        "by_region": (
            f"SELECT "
            f"c.customer_region AS region, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue, "
            f"ROUND(COALESCE(AVG(CAST(f.actual_delivery_days AS DOUBLE)), 0), 1) AS avg_delivery_days, "
            f"ROUND(COALESCE(CAST(COUNT(DISTINCT CASE WHEN f.is_delivered_late THEN f.order_id END) AS DOUBLE) * 100.0 "
            f"/ NULLIF(COUNT(DISTINCT CASE WHEN f.is_delivered THEN f.order_id END), 0), 0), 2) AS late_pct "
            f"{order_joins} {order_where} "
            f"GROUP BY c.customer_region "
            f"ORDER BY revenue DESC"
        ),
        "by_state": (
            f"SELECT "
            f"c.customer_state AS state, "
            f"c.customer_region AS region, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue "
            f"{order_joins} "
            f"{_where_sql(order_clauses + ['c.customer_sk <> -1'])} "
            f"GROUP BY c.customer_state, c.customer_region "
            f"ORDER BY revenue DESC "
            f"LIMIT 10"
        ),
        "top_categories": (
            f"SELECT "
            f"p.product_category_name_english AS category, "
            f"COUNT(*) AS items_sold, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue, "
            f"ROUND(AVG(CAST(f.unit_price AS DOUBLE)), 2) AS avg_price "
            f"{order_joins} "
            f"{_where_sql(order_clauses + ['p.product_sk <> -1'])} "
            f"GROUP BY p.product_category_name_english "
            f"ORDER BY revenue DESC "
            f"LIMIT 10"
        ),
        "payment_mix": (
            f"SELECT "
            f"f.primary_payment_type AS payment_type, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue "
            f"{order_joins} {order_where} "
            f"GROUP BY f.primary_payment_type "
            f"ORDER BY revenue DESC"
        ),
        "product_bands": (
            f"SELECT "
            f"p.size_category, "
            f"p.weight_category, "
            f"COUNT(*) AS items_sold, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue, "
            f"ROUND(AVG(CAST(f.freight_value AS DOUBLE)), 2) AS avg_freight "
            f"{order_joins} "
            f"{_where_sql(order_clauses + ['p.product_sk <> -1'])} "
            f"GROUP BY p.size_category, p.weight_category "
            f"ORDER BY revenue DESC "
            f"LIMIT 10"
        ),
        "top_sellers": (
            f"SELECT "
            f"s.seller_id, "
            f"s.seller_city, "
            f"s.seller_state, "
            f"s.seller_region, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"COUNT(*) AS items_sold, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue, "
            f"ROUND(COALESCE(AVG(CAST(f.actual_delivery_days AS DOUBLE)), 0), 1) AS avg_delivery_days "
            f"{order_joins} "
            f"{_where_sql(order_clauses + ['s.seller_sk <> -1'])} "
            f"GROUP BY s.seller_id, s.seller_city, s.seller_state, s.seller_region "
            f"ORDER BY revenue DESC "
            f"LIMIT 10"
        ),
        "review_distribution": (
            f"SELECT "
            f"r.review_score, "
            f"COUNT(*) AS review_count, "
            f"ROUND(COALESCE(AVG(CAST(r.review_response_time_hours AS DOUBLE)), 0), 1) AS avg_response_hours "
            f"{review_joins} {review_where} "
            f"GROUP BY r.review_score "
            f"ORDER BY r.review_score"
        ),
        "category_reviews": (
            f"WITH order_products AS ("
            f"SELECT DISTINCT order_id, product_sk FROM {GOLD_SCHEMA}.fact_orders"
            f") "
            f"SELECT "
            f"p.product_category_name_english AS category, "
            f"COUNT(*) AS total_reviews, "
            f"ROUND(AVG(CAST(r.review_score AS DOUBLE)), 2) AS avg_score, "
            f"ROUND(CAST(SUM(r.is_positive) AS DOUBLE) * 100.0 / NULLIF(COUNT(*), 0), 2) AS positive_rate_pct "
            f"{review_joins} "
            f"JOIN order_products op ON r.order_id = op.order_id "
            f"JOIN {GOLD_SCHEMA}.dim_product p ON op.product_sk = p.product_sk "
            f"{cat_review_where} "
            f"GROUP BY p.product_category_name_english "
            f"ORDER BY total_reviews DESC "
            f"LIMIT 10"
        ),
        "weekday_pattern": (
            f"SELECT "
            f"d.day_of_week, "
            f"d.day_name, "
            f"d.is_weekend, "
            f"COUNT(DISTINCT f.order_id) AS orders, "
            f"ROUND(CAST(SUM(f.total_item_value) AS DOUBLE), 2) AS revenue "
            f"{order_joins} {order_where} "
            f"GROUP BY d.day_of_week, d.day_name, d.is_weekend "
            f"ORDER BY d.day_of_week"
        ),
    }


def get_olist_dashboard(
    *,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    region: Optional[str] = None,
    category: Optional[str] = None,
    status_category: Optional[str] = None,
) -> Dict[str, Any]:
    queries = build_olist_queries(
        date_from=date_from,
        date_to=date_to,
        region=region,
        category=category,
        status_category=status_category,
    )
    raw = _run_named_queries(queries)
    order_kpis = raw["order_kpis"][0] if raw["order_kpis"] else {}
    review_kpis = raw["review_kpis"][0] if raw["review_kpis"] else {}

    return {
        "domain": "olist",
        "models_used": [
            "fact_orders",
            "fact_reviews",
            "dim_date",
            "dim_customer",
            "dim_product",
            "dim_seller",
        ],
        "kpis": {**order_kpis, **review_kpis},
        "monthly_trend": raw["monthly_trend"],
        "by_region": raw["by_region"],
        "by_state": raw["by_state"],
        "top_categories": raw["top_categories"],
        "payment_mix": raw["payment_mix"],
        "product_bands": raw["product_bands"],
        "top_sellers": raw["top_sellers"],
        "review_distribution": raw["review_distribution"],
        "category_reviews": raw["category_reviews"],
        "weekday_pattern": raw["weekday_pattern"],
        "queries": queries,
    }


def build_clickstream_queries(
    *,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    country: Optional[str] = None,
    device: Optional[str] = None,
    traffic_source: Optional[str] = None,
) -> Dict[str, str]:
    """Build SQL queries for the Clickstream & Digital Storefront Gold star schema."""
    d_from = _clean_date(date_from, "date_from")
    d_to = _clean_date(date_to, "date_to")
    ctry = _clean_text(country, "country")
    dev = _clean_text(device, "device")
    src = _clean_text(traffic_source, "traffic_source")

    shared_clauses: List[str] = []
    date_clauses: List[str] = []

    if d_from:
        shared_clauses.append(f"d.full_date >= DATE {_sql_quote(d_from)}")
        date_clauses.append(f"d.full_date >= DATE {_sql_quote(d_from)}")
    if d_to:
        shared_clauses.append(f"d.full_date <= DATE {_sql_quote(d_to)}")
        date_clauses.append(f"d.full_date <= DATE {_sql_quote(d_to)}")
    if ctry:
        shared_clauses.append(f"c.country = {_sql_quote(ctry)}")
    if dev:
        shared_clauses.append(f"dv.device = {_sql_quote(dev)}")
    if src:
        shared_clauses.append(f"ts.traffic_source = {_sql_quote(src)}")

    shared_where = _where_sql(shared_clauses)

    order_joins = (
        f"FROM {GOLD_SCHEMA}.fact_click_orders o "
        f"JOIN {GOLD_SCHEMA}.dim_date d ON o.date_sk = d.date_sk "
        f"JOIN {GOLD_SCHEMA}.dim_click_customer c ON o.customer_sk = c.customer_sk "
        f"JOIN {GOLD_SCHEMA}.dim_device dv ON o.device_sk = dv.device_sk "
        f"JOIN {GOLD_SCHEMA}.dim_traffic_source ts ON o.source_sk = ts.source_sk"
    )
    session_joins = (
        f"FROM {GOLD_SCHEMA}.fact_sessions s "
        f"JOIN {GOLD_SCHEMA}.dim_date d ON s.date_sk = d.date_sk "
        f"JOIN {GOLD_SCHEMA}.dim_click_customer c ON s.customer_sk = c.customer_sk "
        f"JOIN {GOLD_SCHEMA}.dim_device dv ON s.device_sk = dv.device_sk "
        f"JOIN {GOLD_SCHEMA}.dim_traffic_source ts ON s.source_sk = ts.source_sk"
    )
    event_joins = (
        f"FROM {GOLD_SCHEMA}.fact_clickstream_events e "
        f"JOIN {GOLD_SCHEMA}.dim_date d ON e.date_sk = d.date_sk "
        f"LEFT JOIN {GOLD_SCHEMA}.fact_sessions s ON e.session_sk = s.session_sk "
        f"LEFT JOIN {GOLD_SCHEMA}.dim_click_customer c ON e.customer_sk = c.customer_sk "
        f"LEFT JOIN {GOLD_SCHEMA}.dim_device dv ON s.device_sk = dv.device_sk "
        f"LEFT JOIN {GOLD_SCHEMA}.dim_traffic_source ts ON s.source_sk = ts.source_sk"
    )

    review_clauses = list(date_clauses)
    if ctry or dev or src:
        sub_clauses = []
        if ctry:
            sub_clauses.append(f"cc.country = {_sql_quote(ctry)}")
        if dev:
            sub_clauses.append(f"dd.device = {_sql_quote(dev)}")
        if src:
            sub_clauses.append(f"dts.traffic_source = {_sql_quote(src)}")
        review_clauses.append(
            f"r.order_sk IN ("
            f"SELECT fo.order_sk FROM {GOLD_SCHEMA}.fact_click_orders fo "
            f"JOIN {GOLD_SCHEMA}.dim_click_customer cc ON fo.customer_sk = cc.customer_sk "
            f"JOIN {GOLD_SCHEMA}.dim_device dd ON fo.device_sk = dd.device_sk "
            f"JOIN {GOLD_SCHEMA}.dim_traffic_source dts ON fo.source_sk = dts.source_sk "
            f"WHERE {' AND '.join(sub_clauses)}"
            f")"
        )
    review_where = _where_sql(review_clauses)

    return {
        "order_kpis": (
            f"SELECT "
            f"COUNT(DISTINCT o.order_sk) AS total_orders, "
            f"ROUND(COALESCE(CAST(SUM(o.total_usd) AS DOUBLE), 0), 2) AS total_revenue_usd, "
            f"ROUND(COALESCE(CAST(SUM(o.subtotal_usd) AS DOUBLE), 0), 2) AS subtotal_usd, "
            f"ROUND(COALESCE(AVG(CAST(o.total_usd AS DOUBLE)), 0), 2) AS avg_order_value_usd, "
            f"ROUND(COALESCE(AVG(CAST(o.discount_pct AS DOUBLE)), 0), 2) AS avg_discount_pct, "
            f"COUNT(DISTINCT CASE WHEN o.customer_sk <> -1 THEN o.customer_sk END) AS paying_customers "
            f"{order_joins} {shared_where}"
        ),
        "session_kpis": (
            f"SELECT "
            f"COUNT(DISTINCT s.session_sk) AS total_sessions, "
            f"COUNT(DISTINCT CASE WHEN s.customer_sk <> -1 THEN s.customer_sk END) AS active_visitors, "
            f"ROUND(COALESCE(CAST(COUNT(DISTINCT CASE WHEN c.marketing_opt_in THEN c.customer_sk END) AS DOUBLE) * 100.0 "
            f"/ NULLIF(COUNT(DISTINCT CASE WHEN s.customer_sk <> -1 THEN s.customer_sk END), 0), 0), 2) AS marketing_opt_in_pct "
            f"{session_joins} {shared_where}"
        ),
        "event_kpis": (
            f"SELECT COUNT(*) AS total_events "
            f"{event_joins} {shared_where}"
        ),
        "review_kpis": (
            f"SELECT "
            f"COUNT(*) AS total_reviews, "
            f"ROUND(COALESCE(AVG(CAST(r.rating AS DOUBLE)), 0), 2) AS avg_rating, "
            f"ROUND(COALESCE(CAST(SUM(CASE WHEN UPPER(COALESCE(r.sentiment, '')) = 'POSITIVE' OR r.rating >= 4 THEN 1 ELSE 0 END) AS DOUBLE) * 100.0 "
            f"/ NULLIF(COUNT(*), 0), 0), 2) AS positive_sentiment_pct "
            f"FROM {GOLD_SCHEMA}.fact_click_reviews r "
            f"JOIN {GOLD_SCHEMA}.dim_date d ON r.date_sk = d.date_sk "
            f"{review_where}"
        ),
        "revenue_trend": (
            f"WITH sess AS ("
            f"SELECT d.year_month AS period, COUNT(DISTINCT s.session_sk) AS sessions "
            f"{session_joins} {shared_where} GROUP BY d.year_month"
            f"), ords AS ("
            f"SELECT d.year_month AS period, COUNT(DISTINCT o.order_sk) AS orders, "
            f"ROUND(CAST(SUM(o.total_usd) AS DOUBLE), 2) AS revenue_usd "
            f"{order_joins} {shared_where} GROUP BY d.year_month"
            f") "
            f"SELECT COALESCE(sess.period, ords.period) AS period, "
            f"COALESCE(sess.sessions, 0) AS sessions, "
            f"COALESCE(ords.orders, 0) AS orders, "
            f"COALESCE(ords.revenue_usd, 0.0) AS revenue_usd "
            f"FROM sess FULL OUTER JOIN ords ON sess.period = ords.period "
            f"ORDER BY period"
        ),
        "funnel": (
            f"WITH filtered_events AS ("
            f"SELECT e.event_type, e.session_sk, e.event_sk "
            f"{event_joins} {shared_where}"
            f"), base AS ("
            f"SELECT MAX(cnt) AS top_sessions FROM ("
            f"SELECT COUNT(DISTINCT session_sk) AS cnt FROM filtered_events GROUP BY event_type"
            f")"
            f") "
            f"SELECT "
            f"fe.event_type, "
            f"COUNT(DISTINCT fe.session_sk) AS unique_sessions, "
            f"COUNT(fe.event_sk) AS total_events, "
            f"ROUND(COALESCE(CAST(COUNT(DISTINCT fe.session_sk) AS DOUBLE) * 100.0 "
            f"/ NULLIF((SELECT top_sessions FROM base), 0), 0), 2) AS conversion_rate_pct "
            f"FROM filtered_events fe "
            f"GROUP BY fe.event_type "
            f"ORDER BY unique_sessions DESC, total_events DESC"
        ),
        "by_device": (
            f"WITH s_agg AS ("
            f"SELECT dv.device, COUNT(DISTINCT s.session_sk) AS sessions "
            f"{session_joins} {_where_sql(shared_clauses + ['dv.device_sk <> -1'])} GROUP BY dv.device"
            f"), o_agg AS ("
            f"SELECT dv.device, COUNT(DISTINCT o.order_sk) AS orders, "
            f"ROUND(CAST(SUM(o.total_usd) AS DOUBLE), 2) AS revenue_usd, "
            f"ROUND(AVG(CAST(o.total_usd AS DOUBLE)), 2) AS avg_order_value_usd "
            f"{order_joins} {_where_sql(shared_clauses + ['dv.device_sk <> -1'])} GROUP BY dv.device"
            f") "
            f"SELECT COALESCE(s_agg.device, o_agg.device) AS device, "
            f"COALESCE(s_agg.sessions, 0) AS sessions, "
            f"COALESCE(o_agg.orders, 0) AS orders, "
            f"COALESCE(o_agg.revenue_usd, 0.0) AS revenue_usd, "
            f"COALESCE(o_agg.avg_order_value_usd, 0.0) AS avg_order_value_usd "
            f"FROM s_agg FULL OUTER JOIN o_agg ON s_agg.device = o_agg.device "
            f"ORDER BY revenue_usd DESC"
        ),
        "by_traffic_source": (
            f"WITH s_agg AS ("
            f"SELECT ts.traffic_source, COUNT(DISTINCT s.session_sk) AS sessions "
            f"{session_joins} {_where_sql(shared_clauses + ['ts.source_sk <> -1'])} GROUP BY ts.traffic_source"
            f"), o_agg AS ("
            f"SELECT ts.traffic_source, COUNT(DISTINCT o.order_sk) AS orders, "
            f"ROUND(CAST(SUM(o.total_usd) AS DOUBLE), 2) AS revenue_usd "
            f"{order_joins} {_where_sql(shared_clauses + ['ts.source_sk <> -1'])} GROUP BY ts.traffic_source"
            f") "
            f"SELECT COALESCE(s_agg.traffic_source, o_agg.traffic_source) AS traffic_source, "
            f"COALESCE(s_agg.sessions, 0) AS sessions, "
            f"COALESCE(o_agg.orders, 0) AS orders, "
            f"COALESCE(o_agg.revenue_usd, 0.0) AS revenue_usd, "
            f"ROUND(COALESCE(CAST(o_agg.orders AS DOUBLE) * 100.0 / NULLIF(s_agg.sessions, 0), 0), 2) AS conversion_pct "
            f"FROM s_agg FULL OUTER JOIN o_agg ON s_agg.traffic_source = o_agg.traffic_source "
            f"ORDER BY revenue_usd DESC"
        ),
        "by_country": (
            f"SELECT "
            f"c.country, "
            f"COUNT(DISTINCT o.customer_sk) AS customers, "
            f"COUNT(DISTINCT o.order_sk) AS orders, "
            f"ROUND(CAST(SUM(o.total_usd) AS DOUBLE), 2) AS revenue_usd, "
            f"ROUND(AVG(CAST(o.discount_pct AS DOUBLE)), 2) AS avg_discount_pct "
            f"{order_joins} "
            f"{_where_sql(shared_clauses + ['c.customer_sk <> -1'])} "
            f"GROUP BY c.country "
            f"ORDER BY revenue_usd DESC "
            f"LIMIT 10"
        ),
        "top_products": (
            f"WITH ev AS ("
            f"SELECT e.product_sk, "
            f"SUM(CASE WHEN UPPER(e.event_type) LIKE '%VIEW%' THEN 1 ELSE 0 END) AS page_views, "
            f"SUM(CASE WHEN UPPER(e.event_type) LIKE '%CART%' THEN 1 ELSE 0 END) AS cart_adds, "
            f"SUM(CASE WHEN UPPER(e.event_type) LIKE '%PURCHASE%' THEN COALESCE(e.quantity, 1) ELSE 0 END) AS units_purchased, "
            f"COUNT(*) AS total_events "
            f"{event_joins} {_where_sql(shared_clauses + ['e.product_sk <> -1'])} "
            f"GROUP BY e.product_sk"
            f"), rv AS ("
            f"SELECT r.product_sk, COUNT(*) AS review_count, "
            f"ROUND(AVG(CAST(r.rating AS DOUBLE)), 2) AS avg_rating "
            f"FROM {GOLD_SCHEMA}.fact_click_reviews r "
            f"JOIN {GOLD_SCHEMA}.dim_date d ON r.date_sk = d.date_sk "
            f"{review_where} "
            f"GROUP BY r.product_sk"
            f") "
            f"SELECT "
            f"p.product_name, "
            f"p.product_category, "
            f"ROUND(COALESCE(CAST(p.price_usd AS DOUBLE), 0), 2) AS price_usd, "
            f"ROUND(COALESCE(CAST(p.margin_usd AS DOUBLE), 0), 2) AS margin_usd, "
            f"ROUND(COALESCE(CAST(p.margin_usd AS DOUBLE) * 100.0 / NULLIF(CAST(p.price_usd AS DOUBLE), 0), 0), 1) AS margin_pct, "
            f"COALESCE(ev.page_views, 0) AS page_views, "
            f"COALESCE(ev.cart_adds, 0) AS cart_adds, "
            f"COALESCE(ev.units_purchased, 0) AS units_purchased, "
            f"COALESCE(rv.review_count, 0) AS review_count, "
            f"COALESCE(rv.avg_rating, 0.0) AS avg_rating "
            f"FROM {GOLD_SCHEMA}.dim_click_product p "
            f"LEFT JOIN ev ON p.product_sk = ev.product_sk "
            f"LEFT JOIN rv ON p.product_sk = rv.product_sk "
            f"WHERE p.product_sk <> -1 "
            f"ORDER BY COALESCE(ev.units_purchased, 0) DESC, COALESCE(ev.total_events, 0) DESC, margin_usd DESC "
            f"LIMIT 10"
        ),
        "sentiment_breakdown": (
            f"SELECT "
            f"COALESCE(UPPER(r.sentiment), 'UNKNOWN') AS sentiment, "
            f"COUNT(*) AS review_count, "
            f"ROUND(AVG(CAST(r.rating AS DOUBLE)), 2) AS avg_rating "
            f"FROM {GOLD_SCHEMA}.fact_click_reviews r "
            f"JOIN {GOLD_SCHEMA}.dim_date d ON r.date_sk = d.date_sk "
            f"{review_where} "
            f"GROUP BY COALESCE(UPPER(r.sentiment), 'UNKNOWN') "
            f"ORDER BY review_count DESC"
        ),
        "customer_segments": (
            f"SELECT "
            f"CASE "
            f"WHEN c.age IS NULL THEN 'Unknown' "
            f"WHEN c.age < 25 THEN '18-24' "
            f"WHEN c.age < 35 THEN '25-34' "
            f"WHEN c.age < 45 THEN '35-44' "
            f"WHEN c.age < 55 THEN '45-54' "
            f"ELSE '55+' END AS age_group, "
            f"COUNT(DISTINCT c.customer_sk) AS customers, "
            f"COUNT(DISTINCT o.order_sk) AS orders, "
            f"ROUND(COALESCE(CAST(SUM(o.total_usd) AS DOUBLE), 0), 2) AS revenue_usd "
            f"{order_joins} "
            f"{_where_sql(shared_clauses + ['c.customer_sk <> -1'])} "
            f"GROUP BY 1 "
            f"ORDER BY revenue_usd DESC"
        ),
    }


def get_clickstream_dashboard(
    *,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    country: Optional[str] = None,
    device: Optional[str] = None,
    traffic_source: Optional[str] = None,
) -> Dict[str, Any]:
    queries = build_clickstream_queries(
        date_from=date_from,
        date_to=date_to,
        country=country,
        device=device,
        traffic_source=traffic_source,
    )
    raw = _run_named_queries(queries)
    order_kpis = raw["order_kpis"][0] if raw["order_kpis"] else {}
    session_kpis = raw["session_kpis"][0] if raw["session_kpis"] else {}
    event_kpis = raw["event_kpis"][0] if raw["event_kpis"] else {}
    review_kpis = raw["review_kpis"][0] if raw["review_kpis"] else {}

    total_sessions = session_kpis.get("total_sessions") or 0
    total_orders = order_kpis.get("total_orders") or 0
    session_to_order_pct = round((total_orders * 100.0 / total_sessions), 2) if total_sessions else 0.0

    return {
        "domain": "clickstream",
        "models_used": [
            "fact_click_orders",
            "fact_sessions",
            "fact_clickstream_events",
            "fact_click_reviews",
            "dim_date",
            "dim_click_customer",
            "dim_click_product",
            "dim_device",
            "dim_traffic_source",
        ],
        "kpis": {
            **order_kpis,
            **session_kpis,
            **event_kpis,
            **review_kpis,
            "session_to_order_pct": session_to_order_pct,
        },
        "revenue_trend": raw["revenue_trend"],
        "funnel": raw["funnel"],
        "by_device": raw["by_device"],
        "by_traffic_source": raw["by_traffic_source"],
        "by_country": raw["by_country"],
        "top_products": raw["top_products"],
        "sentiment_breakdown": raw["sentiment_breakdown"],
        "customer_segments": raw["customer_segments"],
        "queries": queries,
    }
