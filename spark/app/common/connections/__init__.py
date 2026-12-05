"""Object-oriented source connections package (JDBC databases & Kafka).

Each connection type lives in its own module under ``common/connections/<name>.py``:
  - ``SourceConnection`` / ``JdbcConnection``  (``base.py``)
  - ``PostgresConnection``                     (``postgres.py``)
  - ``MySqlConnection``                        (``mysql.py``)
  - ``SqlServerConnection``                    (``sqlserver.py``)
  - ``KafkaConnection``                        (``kafka.py``)
  - ``ConnectionRegistry`` / ``build_jdbc_connection`` / ``resolve_connection`` (``registry.py``)
"""

from __future__ import annotations

from common.connections.base import JdbcConnection, SourceConnection
from common.connections.kafka import KafkaConnection
from common.connections.mysql import MySqlConnection
from common.connections.postgres import PostgresConnection
from common.connections.registry import (
    CONNECTION_TYPES,
    JDBC_CONNECTION_CLASSES,
    ConnectionRegistry,
    build_jdbc_connection,
    expand_env,
    resolve_connection,
)
from common.connections.sqlserver import SqlServerConnection

__all__ = [
    "CONNECTION_TYPES",
    "ConnectionRegistry",
    "JDBC_CONNECTION_CLASSES",
    "JdbcConnection",
    "KafkaConnection",
    "MySqlConnection",
    "PostgresConnection",
    "SourceConnection",
    "SqlServerConnection",
    "build_jdbc_connection",
    "expand_env",
    "resolve_connection",
]
