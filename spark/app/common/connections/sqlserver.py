"""Microsoft SQL Server JDBC connection."""

from __future__ import annotations

from common.connections.base import JdbcConnection


class SqlServerConnection(JdbcConnection):
    """SQL Server JDBC connection (bracket-quoted identifiers)."""

    name = "sqlserver"
    url_prefixes = ("jdbc:sqlserver:",)
    default_driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"

    def quote_identifier(self, identifier: str) -> str:
        return "[" + identifier.replace("]", "]]") + "]"
