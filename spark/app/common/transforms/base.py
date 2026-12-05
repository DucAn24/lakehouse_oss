"""Abstract base classes for OOP column and DataFrame transforms."""

from __future__ import annotations

from abc import ABC, abstractmethod

from pyspark.sql import Column, DataFrame, SparkSession


class ColumnTransform(ABC):
    """Base class for single-column transforms."""

    name: str

    @abstractmethod
    def apply(self, column: Column) -> Column:
        """Transform a Spark Column and return the transformed Column."""

    def __call__(self, column: Column) -> Column:
        return self.apply(column)


class DataFrameTransform(ABC):
    """Base class for DataFrame-level transforms."""

    name: str

    @abstractmethod
    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        """Transform ``df`` and return the resulting DataFrame."""

    def __call__(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        return self.apply(spark, df)


class TransformPipeline(DataFrameTransform):
    """Executes an ordered sequence of DataFrameTransform steps."""

    name = "pipeline"

    def __init__(self, steps: list[DataFrameTransform] | None = None) -> None:
        self.steps: list[DataFrameTransform] = list(steps or [])

    def add(self, step: DataFrameTransform) -> TransformPipeline:
        self.steps.append(step)
        return self

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        result = df
        for step in self.steps:
            result = step.apply(spark, result)
        return result
