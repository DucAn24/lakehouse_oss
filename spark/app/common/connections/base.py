"""Abstract base classes for OOP source connections (JDBC databases, Kafka)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession


class SourceConnection(ABC):
    """Base class for all data-source connections (Kafka, JDBC databases, ...)."""

    name: str

    @abstractmethod
    def read(self, spark: SparkSession, **kwargs: Any) -> DataFrame:
        """Read a Spark DataFrame from this source."""

    def __call__(self, spark: SparkSession, **kwargs: Any) -> DataFrame:
        return self.read(spark, **kwargs)


class JdbcConnection(SourceConnection):
    """Base OOP JDBC database connection with dialect-aware SQL quoting and Spark reading."""

    name = "jdbc"
    url_prefixes: tuple[str, ...] = ("jdbc:",)
    default_driver: str | None = None

    def __init__(
        self,
        url: str,
        user: str | None = None,
        password: str | None = None,
        driver: str | None = None,
        properties: dict[str, str] | None = None,
        fetchsize: int = 10000,
    ) -> None:
        self.url = url
        self.user = user
        self.password = password
        self.driver = driver or self.default_driver
        self.properties: dict[str, str] = dict(properties or {})
        self.fetchsize = fetchsize

    def quote_identifier(self, identifier: str) -> str:
        """Quote a column identifier using ANSI double quotes (overridden by dialect subclasses)."""
        return '"' + identifier.replace('"', '""') + '"'

    def sql_literal(self, value: Any) -> str:
        """Render a watermark / window bound as a SQL literal."""
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float)):
            return repr(value)
        if isinstance(value, datetime):
            text = value.replace(tzinfo=None).isoformat(sep=" ")
        elif isinstance(value, date):
            text = value.isoformat()
        else:
            text = str(value)
        return "'" + text.replace("'", "''") + "'"

    def build_query(
        self,
        columns: list[str] | tuple[str, ...],
        *,
        table: str | None = None,
        query: str | None = None,
        where: str | None = None,
    ) -> str:
        """Build a SELECT over `table` or `(query) src` with optional WHERE predicate."""
        if (table is None) == (query is None):
            raise ValueError("Specify exactly one of `table` or `query`")
        cols = ", ".join(self.quote_identifier(c) for c in columns)
        source = table if table else f"({query.strip()}) src"
        sql = f"SELECT {cols} FROM {source}"
        return f"{sql} WHERE {where}" if where else sql

    def read(self, spark: SparkSession, *, query: str, fetchsize: int | None = None) -> DataFrame:
        """Execute `query` over JDBC and return the resulting Spark DataFrame."""
        reader = (
            spark.read.format("jdbc")
            .option("url", self.url)
            .option("query", query)
            .option("fetchsize", str(fetchsize or self.fetchsize))
        )
        if self.user:
            reader = reader.option("user", self.user)
        if self.password:
            reader = reader.option("password", self.password)
        if self.driver:
            reader = reader.option("driver", self.driver)
        for key, value in self.properties.items():
            reader = reader.option(key, value)
        return reader.load()

    def to_dict(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "user": self.user,
            "password": self.password,
            "driver": self.driver,
            "properties": dict(self.properties),
        }
