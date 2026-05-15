"""
Build silver.stations and silver.bikes from bronze.trips.

Single Spark submit covering ALL cities (one cold start instead of five).
silver.operators is seeded separately via pyiceberg before this job runs.

Stations:
  - Union of (start_station_id, start_station_name, start_lat, start_lng)
    and (end_station_id, end_station_name, end_lat, end_lng) per trip.
  - Group by (city, source_station_id).
  - station_name = name from the latest non-null observation (max_by ts).
  - lat / lng = coords from the latest non-null observation (max_by ts).
  - operator_sk via join to silver.operators on city (POC: each city has
    exactly one operator).
  - first_seen_at = min(started_at_ts), last_seen_at = max(started_at_ts).
  - station_sk = abs(hash(city || source_station_id)), same function used
    by silver_load_job to write station_start_sk / station_end_sk on trips
    so the FK joins line up without a lookup table.

Bikes:
  - One row per (city, operator, rideable_type). PLAN.md note: public
    datasets do not expose stable bike identifiers, so source_bike_id is
    NULL and the entity is operational rather than physical.
  - bike_sk = abs(hash(city || operator || rideable_type)), same as the
    trips-side bike_sk.

MERGE INTO both targets so re-runs converge. JVM-only expressions.
"""
from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_TABLE = "lakehouse.bronze.trips"
OPERATORS_TABLE = "lakehouse.silver.operators"
STATIONS_TABLE = "lakehouse.silver.stations"
BIKES_TABLE = "lakehouse.silver.bikes"


def main() -> int:
    spark = (
        SparkSession.builder
        .appName("silver_dimensions")
        .getOrCreate()
    )

    bronze = spark.table(BRONZE_TABLE)
    operators = spark.table(OPERATORS_TABLE).select("operator_sk", "city")

    # ------------------------------------------------------------------
    # Stations: union start + end into one long form, group by station.
    # ------------------------------------------------------------------
    start_rows = bronze.select(
        F.col("city"),
        F.col("start_station_id").alias("source_station_id"),
        F.col("start_station_name").alias("station_name"),
        F.col("start_lat").cast("double").alias("lat"),
        F.col("start_lng").cast("double").alias("lng"),
        F.col("started_at_ts").alias("ts"),
    )
    end_rows = bronze.select(
        F.col("city"),
        F.col("end_station_id").alias("source_station_id"),
        F.col("end_station_name").alias("station_name"),
        F.col("end_lat").cast("double").alias("lat"),
        F.col("end_lng").cast("double").alias("lng"),
        F.col("ended_at_ts").alias("ts"),
    )
    stations_long = start_rows.unionByName(end_rows).where(
        F.col("source_station_id").isNotNull()
    )

    # station_name from the latest non-null observation per station.
    # max_by(name, ts) on the null-filtered subset is deterministic across
    # Spark runs; F.first() on an unordered groupBy is not.
    name_by_latest = (
        stations_long
        .where(F.col("station_name").isNotNull())
        .groupBy("city", "source_station_id")
        .agg(F.max_by("station_name", "ts").alias("station_name"))
    )

    # lat/lng from the latest observation that has valid coordinates.
    # avg() drifts when GPS fixes vary in quality; latest non-null is
    # more likely to reflect the current physical location after moves.
    coords_by_latest = (
        stations_long
        .where(F.col("lat").isNotNull() & F.col("lng").isNotNull())
        .groupBy("city", "source_station_id")
        .agg(
            F.max_by("lat", "ts").alias("lat"),
            F.max_by("lng", "ts").alias("lng"),
        )
    )

    stations_agg = (
        stations_long
        .groupBy("city", "source_station_id")
        .agg(
            F.min("ts").alias("first_seen_at"),
            F.max("ts").alias("last_seen_at"),
        )
        .join(name_by_latest, on=["city", "source_station_id"], how="left")
        .join(coords_by_latest, on=["city", "source_station_id"], how="left")
    )

    # Attach operator_sk via city join.
    stations = (
        stations_agg.join(F.broadcast(operators), on="city", how="left")
        .withColumn(
            "station_sk",
            F.abs(F.hash(F.concat_ws("|", F.col("city"), F.col("source_station_id")))).cast("long"),
        )
        .select(
            "station_sk",
            "source_station_id",
            "station_name",
            "city",
            "operator_sk",
            "lat",
            "lng",
            "first_seen_at",
            "last_seen_at",
        )
        .repartition(8, F.col("station_sk"))
    )

    stations.createOrReplaceTempView("stations_src")
    spark.sql(
        f"""
        MERGE INTO {STATIONS_TABLE} t
        USING stations_src s
        ON t.station_sk = s.station_sk
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    stations_rows = spark.table(STATIONS_TABLE).count()

    # ------------------------------------------------------------------
    # Bikes: one row per (city, operator, rideable_type).
    # ------------------------------------------------------------------
    bikes_agg = (
        bronze
        .where(F.col("rideable_type").isNotNull())
        .groupBy("city", "operator", "rideable_type")
        .agg(
            F.min("started_at_ts").alias("first_seen_at"),
            F.max("ended_at_ts").alias("last_seen_at"),
        )
    )

    bikes = (
        bikes_agg.join(F.broadcast(operators), on="city", how="left")
        .withColumn(
            "bike_sk",
            F.abs(F.hash(
                F.concat_ws("|", F.col("city"), F.col("operator"), F.col("rideable_type"))
            )).cast("long"),
        )
        .withColumn("source_bike_id", F.lit(None).cast("string"))
        .select(
            "bike_sk",
            "source_bike_id",
            "city",
            "operator_sk",
            "rideable_type",
            "first_seen_at",
            "last_seen_at",
        )
    )

    bikes.createOrReplaceTempView("bikes_src")
    spark.sql(
        f"""
        MERGE INTO {BIKES_TABLE} t
        USING bikes_src s
        ON t.bike_sk = s.bike_sk
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    bikes_rows = spark.table(BIKES_TABLE).count()

    print(
        f"SILVER_DIMENSIONS_RESULT stations={stations_rows} bikes={bikes_rows} "
        f"app_id={spark.sparkContext.applicationId}"
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
