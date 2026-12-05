import logging
import os
import re
from typing import Dict, List, Any
from fastapi import HTTPException
from config import get_sql_file_path, validate_sql_file_exists
from core import execute_query

logger = logging.getLogger(__name__)


_FILTER_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$")
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?$")
_NUMBER_LITERAL = re.compile(r"^-?\d+(?:\.\d+)?$")


def _validate_filter_identifier(identifier: str) -> str:
    if not _FILTER_IDENTIFIER.fullmatch(identifier):
        raise ValueError("Invalid filter column.")
    return identifier


def _escape_sql_literal(value: Any) -> str:
    return str(value).replace("'", "''")


def _format_comparison_literal(value: Any) -> str:
    """Format a range-filter value as a Trino DATE, TIMESTAMP, numeric, or string literal."""
    text = str(value).strip()
    if _ISO_DATE.fullmatch(text):
        return f"DATE'{text}'"
    if _ISO_TIMESTAMP.fullmatch(text):
        return f"TIMESTAMP '{text.replace('T', ' ')}'"
    if _NUMBER_LITERAL.fullmatch(text):
        return text
    return f"'{_escape_sql_literal(text)}'"


def _escape_like_literal(value: Any) -> str:
    escaped = str(value).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return _escape_sql_literal(escaped)


def load_sql_file(sql_file_name: str) -> str:
    if not validate_sql_file_exists(sql_file_name):
        raise HTTPException(status_code=404, detail=f"SQL file {sql_file_name} not found")

    sql_path = get_sql_file_path(sql_file_name)

    if not os.path.exists(sql_path):
        raise HTTPException(status_code=404, detail=f"SQL file {sql_path} not found")

    with open(sql_path, "r", encoding="utf-8") as f:
        return f.read().strip()


def build_dynamic_filters(base_sql: str, filters: Dict[str, Any]) -> str:
    clean_sql = base_sql.strip().rstrip(";").strip()
    if not filters:
        return clean_sql

    where_conditions = []

    for key, value in filters.items():
        if value is not None and value != "":
            if key.endswith("_from"):
                column = key.removesuffix("_from")
                where_conditions.append(f"{_validate_filter_identifier(column)} >= {_format_comparison_literal(value)}")

            elif key.endswith("_gte"):
                column = key.removesuffix("_gte")
                where_conditions.append(f"{_validate_filter_identifier(column)} >= {_format_comparison_literal(value)}")

            elif key.endswith("_to"):
                column = key.removesuffix("_to")
                where_conditions.append(f"{_validate_filter_identifier(column)} <= {_format_comparison_literal(value)}")

            elif key.endswith("_lte"):
                column = key.removesuffix("_lte")
                where_conditions.append(f"{_validate_filter_identifier(column)} <= {_format_comparison_literal(value)}")

            elif key.endswith("_gt"):
                column = key.removesuffix("_gt")
                where_conditions.append(f"{_validate_filter_identifier(column)} > {_format_comparison_literal(value)}")

            elif key.endswith("_lt"):
                column = key.removesuffix("_lt")
                where_conditions.append(f"{_validate_filter_identifier(column)} < {_format_comparison_literal(value)}")

            elif key.endswith("_like"):
                column = key.removesuffix("_like")
                escaped_value = _escape_like_literal(value)
                where_conditions.append(f"{_validate_filter_identifier(column)} LIKE '%{escaped_value}%' ESCAPE '\\'")

            elif key.endswith("_in"):
                column = key.removesuffix("_in")
                values = str(value).split(",")
                values_str = "','".join(_escape_sql_literal(item.strip()) for item in values)
                where_conditions.append(f"{_validate_filter_identifier(column)} IN ('{values_str}')")

            else:
                where_conditions.append(f"{_validate_filter_identifier(key)} = '{_escape_sql_literal(value)}'")

    if where_conditions:
        # Wrap base_sql as a subquery so templates with GROUP BY / ORDER BY / LIMIT / subqueries stay valid.
        return f"SELECT * FROM ({clean_sql}) AS _base WHERE {' AND '.join(where_conditions)}"

    return clean_sql


def execute_sql_with_filters(sql_file_name: str, filters: Dict[str, Any] = None, limit: int = 1000) -> List[Dict]:
    try:
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ValueError("Query limit must be a positive integer.")
        limit = min(limit, 1000)
        base_sql = load_sql_file(sql_file_name)

        filtered_sql = build_dynamic_filters(base_sql, filters or {}).strip().rstrip(";")
        filtered_sql = f"SELECT * FROM ({filtered_sql}) AS _q LIMIT {limit}"

        result = execute_query(filtered_sql)

        return result["data"]

    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception:
        logger.exception("Filtered SQL query failed for %s", sql_file_name)
        raise HTTPException(status_code=500, detail="Query execution failed.")


def get_sql_schema(sql_file_name: str) -> Dict:
    try:
        base_sql = load_sql_file(sql_file_name).strip().rstrip(";").strip()

        schema_sql = f"SELECT * FROM ({base_sql}) AS _s LIMIT 1"

        result = execute_query(schema_sql)

        # Extract column information
        columns = []
        if result["data"]:
            sample_row = result["data"][0]
            for column_name, value in sample_row.items():
                columns.append({"name": column_name, "example": value})

        return {
            "sql_file": sql_file_name,
            "columns": columns,
            "filter_examples": {
                "exact_match": "?column_name=value",
                "greater_than": "?column_name_gte=value",
                "less_than": "?column_name_lte=value",
                "date_range": "?date_from=2024-01-01&date_to=2024-12-31",
                "like_search": "?column_name_like=search_term",
                "in_list": "?column_name_in=value1,value2,value3",
            },
        }

    except HTTPException:
        raise
    except Exception:
        logger.exception("Schema lookup failed for %s", sql_file_name)
        raise HTTPException(status_code=500, detail="Failed to retrieve schema.")
