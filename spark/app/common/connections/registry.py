"""Connection registry & factory (resolves ``metadata/connections.yml`` into OOP connection objects)."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

from common.connections.base import JdbcConnection, SourceConnection
from common.connections.kafka import KafkaConnection
from common.connections.mysql import MySqlConnection
from common.connections.postgres import PostgresConnection
from common.connections.sqlserver import SqlServerConnection
from common.metadata import METADATA_DIR, jdbc_connections

_ENV_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")

JDBC_CONNECTION_CLASSES: tuple[type[JdbcConnection], ...] = (
    PostgresConnection,
    MySqlConnection,
    SqlServerConnection,
)

CONNECTION_TYPES: dict[str, type[SourceConnection]] = {
    cls.name: cls for cls in (JdbcConnection, *JDBC_CONNECTION_CLASSES, KafkaConnection)
}


def expand_env(value: Any, where: str) -> Any:
    """Resolve ``${VAR}`` and ``${VAR:-default}`` placeholders from ``os.environ``."""
    if not isinstance(value, str):
        return value

    def repl(match: re.Match) -> str:
        name, default = match.group(1), match.group(2)
        resolved = os.environ.get(name)
        if resolved is None or resolved == "":
            if default is None:
                raise KeyError(f"{where}: environment variable {name} is not set")
            return default
        return resolved

    return _ENV_VAR.sub(repl, value)


def build_jdbc_connection(
    url: str,
    *,
    user: str | None = None,
    password: str | None = None,
    driver: str | None = None,
    properties: dict[str, str] | None = None,
    fetchsize: int = 10000,
) -> JdbcConnection:
    """Instantiate the dialect-specific ``JdbcConnection`` matching ``url``."""
    for cls in JDBC_CONNECTION_CLASSES:
        if url.startswith(cls.url_prefixes):
            return cls(url=url, user=user, password=password, driver=driver, properties=properties, fetchsize=fetchsize)
    return JdbcConnection(url=url, user=user, password=password, driver=driver, properties=properties, fetchsize=fetchsize)


class ConnectionRegistry:
    """Resolves named JDBC connections declared in ``metadata/connections.yml``."""

    def __init__(self, metadata_dir: Path = METADATA_DIR) -> None:
        self.metadata_dir = metadata_dir

    def get(self, name: str) -> JdbcConnection:
        """Return a resolved ``JdbcConnection`` for ``name``."""
        connections = jdbc_connections(self.metadata_dir)
        if name not in connections:
            raise KeyError(f"JDBC connection {name!r} is not defined in {self.metadata_dir / 'connections.yml'}")
        raw = connections[name]
        where = f"connection {name}"
        url = str(expand_env(raw["url"], f"{where}.url"))
        user = expand_env(raw.get("user"), f"{where}.user")
        password = expand_env(raw.get("password"), f"{where}.password")
        driver = expand_env(raw.get("driver"), f"{where}.driver")
        properties = {
            str(k): str(expand_env(v, f"{where}.properties.{k}"))
            for k, v in (raw.get("properties") or {}).items()
        }
        return build_jdbc_connection(
            url=url,
            user=str(user) if user is not None else None,
            password=str(password) if password is not None else None,
            driver=str(driver) if driver is not None else None,
            properties=properties,
        )

    def names(self) -> list[str]:
        return sorted(jdbc_connections(self.metadata_dir))


def resolve_connection(name: str, metadata_dir: Path = METADATA_DIR) -> JdbcConnection:
    """Resolve connection ``name`` from ``metadata/connections.yml`` into a ``JdbcConnection``."""
    return ConnectionRegistry(metadata_dir=metadata_dir).get(name)
