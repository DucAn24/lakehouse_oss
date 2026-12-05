"""MySQL / MariaDB JDBC connection."""

from __future__ import annotations

from common.connections.base import JdbcConnection


class MySqlConnection(JdbcConnection):
    """MySQL and MariaDB JDBC connection (backtick-quoted identifiers)."""

    name = "mysql"
    url_prefixes = ("jdbc:mysql:", "jdbc:mariadb:")
    default_driver = "com.mysql.cj.jdbc.Driver"

    def quote_identifier(self, identifier: str) -> str:
        return "`" + identifier.replace("`", "``") + "`"
