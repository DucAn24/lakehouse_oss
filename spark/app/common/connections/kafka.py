"""Apache Kafka batch source connection (Debezium CDC topics)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from common.config import KAFKA_BOOTSTRAP
from common.connections.base import SourceConnection


class KafkaConnection(SourceConnection):
    """Reads a Kafka topic in batch mode from earliest to latest offset."""

    name = "kafka"

    def __init__(
        self,
        bootstrap_servers: str = KAFKA_BOOTSTRAP,
        starting_offsets: str = "earliest",
        ending_offsets: str = "latest",
        options: dict[str, str] | None = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.starting_offsets = starting_offsets
        self.ending_offsets = ending_offsets
        self.options: dict[str, str] = dict(options or {})

    def read(self, spark: SparkSession, *, topic: str) -> DataFrame:
        reader = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", self.starting_offsets)
            .option("endingOffsets", self.ending_offsets)
        )
        for key, value in self.options.items():
            reader = reader.option(key, value)
        return reader.load()
