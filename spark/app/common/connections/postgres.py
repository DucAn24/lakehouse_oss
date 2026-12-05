"""PostgreSQL JDBC connection."""

from __future__ import annotations

from common.connections.base import JdbcConnection


class PostgresConnection(JdbcConnection):
    """PostgreSQL JDBC connection (ANSI double-quote identifiers, org.postgresql.Driver)."""

    name = "postgres"
    url_prefixes = ("jdbc:postgresql:",)
    default_driver = "org.postgresql.Driver"
