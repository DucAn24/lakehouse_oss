"""OOP custom enrichment transforms referenced by silver table metadata (`custom_transform:`).

Enrichments subclass ``DataFrameTransform`` and can be referenced in YAML either by class
(``common.enrichments.GeolocationEnrichment``) or by functional wrapper
(``common.enrichments.add_geolocation``).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import avg, col, round as spark_round, row_number, trim, upper
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window

from common.tables import table_id
from common.transforms import DataFrameTransform


class GeolocationEnrichment(DataFrameTransform):
    """Left-join aggregated latitude/longitude from bronze geolocation by zip code prefix."""

    name = "geolocation_enrichment"

    def __init__(
        self,
        zip_col: str,
        lat_col: str,
        lng_col: str,
        source_table: str = "olist_geolocation",
    ) -> None:
        self.zip_col = zip_col
        self.lat_col = lat_col
        self.lng_col = lng_col
        self.source_table = source_table

    def _build_geo_lookup(self, spark: SparkSession) -> DataFrame:
        df = spark.table(table_id("bronze", self.source_table))
        df_clean = df.filter(col("op") != "d").select("after.*")

        df_typed = df_clean.select(
            trim(col("geolocation_zip_code_prefix")).alias("zip_code_prefix"),
            col("geolocation_lat").cast(DoubleType()).alias("latitude"),
            col("geolocation_lng").cast(DoubleType()).alias("longitude"),
            upper(trim(col("geolocation_city"))).alias("geo_city"),
            upper(trim(col("geolocation_state"))).alias("geo_state"),
        ).filter(
            col("zip_code_prefix").isNotNull()
            & col("latitude").between(-90, 90)
            & col("longitude").between(-180, 180)
        )

        df_agg = df_typed.groupBy("zip_code_prefix", "geo_city", "geo_state").agg(
            spark_round(avg("latitude"), 6).alias("avg_latitude"),
            spark_round(avg("longitude"), 6).alias("avg_longitude"),
        )

        w = Window.partitionBy("zip_code_prefix").orderBy(col("avg_latitude"))
        return df_agg.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")

    def apply(self, spark: SparkSession, df: DataFrame) -> DataFrame:
        df_geo = self._build_geo_lookup(spark)
        return (
            df.join(df_geo, df[self.zip_col] == df_geo["zip_code_prefix"], "left")
            .drop("zip_code_prefix", "geo_city", "geo_state")
            .withColumnRenamed("avg_latitude", self.lat_col)
            .withColumnRenamed("avg_longitude", self.lng_col)
        )


def add_geolocation(
    spark: SparkSession,
    df: DataFrame,
    zip_col: str,
    lat_col: str,
    lng_col: str,
    source_table: str = "olist_geolocation",
) -> DataFrame:
    """Functional wrapper around ``GeolocationEnrichment``."""
    return GeolocationEnrichment(
        zip_col=zip_col,
        lat_col=lat_col,
        lng_col=lng_col,
        source_table=source_table,
    ).apply(spark, df)
