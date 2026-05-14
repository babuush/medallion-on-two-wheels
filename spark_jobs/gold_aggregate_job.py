"""
Build 7 gold business tables from silver.trips (+ silver.riders for rider
behavior, + silver.stations for utilization rank).

Cadence: partition-level recompute. Each gold table partitions by city,
and ops.gold_manifest records (gold_table, city, silver_snapshot_id,
status). The job:
  1. Reads silver.trips current main snapshot_id.
  2. Loads the set of (gold_table, city) tuples already built against
     that snapshot from ops.gold_manifest.
  3. For each (gold_table, city) NOT in that set, computes the slice
     and writes via DataFrameWriterV2.overwritePartitions(), which
     replaces only the touched city partition.
  4. Appends a success entry to ops.gold_manifest.

POC simplifications:
  - Single-snapshot tracking; if silver is re-MERGEd, every city partition
    rebuilds. Diffing per partition (e.g., monthly changedness) is bigger
    machinery and is deferred to Step 6.5.
  - Seasonal demand uses calendar quarter as a proxy for weather, since
    no weather API is integrated (PLAN.md "Future Improvements").
"""
from __future__ import annotations

import sys
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

CITIES: tuple[str, ...] = ("nyc", "jc", "chicago", "dc", "sf")
GOLD_TABLES: tuple[str, ...] = (
    "demand_patterns",
    "station_utilization",
    "ridership_growth",
    "rider_behavior_segments",
    "electrification_trends",
    "seasonal_demand",
    "operational_efficiency_metrics",
)

SILVER_TRIPS = "lakehouse.silver.trips"
SILVER_RIDERS = "lakehouse.silver.riders"
SILVER_STATIONS = "lakehouse.silver.stations"
GOLD = "lakehouse.gold"
MANIFEST = "lakehouse.ops.gold_manifest"

AM_PEAK = (6, 10)
PM_PEAK = (16, 20)


# --------------------------------------------------------------------------- #
# Per-table builders. Each takes (spark, city) and returns a DataFrame whose
# city column is already pinned, so overwritePartitions() replaces only that
# city's slice.
# --------------------------------------------------------------------------- #

def _demand_patterns(spark: SparkSession, city: str) -> DataFrame:
    return (
        spark.table(SILVER_TRIPS)
        .where(F.col("city") == city)
        .where(F.col("started_at").isNotNull())
        .groupBy(
            F.lit(city).alias("city"),
            F.dayofweek("started_at").alias("day_of_week"),
            F.hour("started_at").alias("hour_of_day"),
        )
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.avg("trip_duration_minutes").alias("avg_duration_minutes"),
            F.avg(F.when(F.col("member_casual") == F.lit("member"), 1.0).otherwise(0.0)).alias("member_share"),
        )
    )


def _station_utilization(spark: SparkSession, city: str) -> DataFrame:
    trips = spark.table(SILVER_TRIPS).where(F.col("city") == city)
    stations = (
        spark.table(SILVER_STATIONS)
        .where(F.col("city") == city)
        .select("station_sk", "station_name")
    )
    starts = (
        trips.where(F.col("station_start_sk").isNotNull())
        .groupBy(F.col("station_start_sk").alias("station_sk"))
        .agg(F.count(F.lit(1)).alias("starts_count"))
    )
    ends = (
        trips.where(F.col("station_end_sk").isNotNull())
        .groupBy(F.col("station_end_sk").alias("station_sk"))
        .agg(F.count(F.lit(1)).alias("ends_count"))
    )
    joined = (
        stations
        .join(starts, "station_sk", "left")
        .join(ends, "station_sk", "left")
        .na.fill({"starts_count": 0, "ends_count": 0})
        .withColumn("total_count", F.col("starts_count") + F.col("ends_count"))
        .withColumn(
            "imbalance_ratio",
            F.when(
                F.col("total_count") > 0,
                (F.col("starts_count") - F.col("ends_count")).cast("double") / F.col("total_count"),
            ).otherwise(F.lit(None).cast("double")),
        )
    )

    w_rank = Window.orderBy(F.col("total_count").desc())
    n = joined.count() or 1
    return (
        joined.withColumn("city", F.lit(city))
        .withColumn("utilization_rank", F.row_number().over(w_rank))
        .withColumn(
            "utilization_decile",
            F.least(F.lit(10), F.ceil(F.col("utilization_rank").cast("double") * F.lit(10) / F.lit(n))).cast("int"),
        )
        .select(
            "city", "station_sk", "station_name",
            "starts_count", "ends_count", "total_count",
            "imbalance_ratio", "utilization_rank", "utilization_decile",
        )
    )


def _ridership_growth(spark: SparkSession, city: str) -> DataFrame:
    monthly = (
        spark.table(SILVER_TRIPS)
        .where(F.col("city") == city)
        .where(F.col("started_at").isNotNull())
        .groupBy(F.date_format("started_at", "yyyy-MM").alias("year_month"))
        .agg(F.count(F.lit(1)).alias("trip_count"))
    )
    w_lag1 = Window.orderBy("year_month")
    w_lag12 = Window.orderBy("year_month")
    return (
        monthly
        .withColumn("prev_month", F.lag("trip_count", 1).over(w_lag1))
        .withColumn("prev_year", F.lag("trip_count", 12).over(w_lag12))
        .withColumn(
            "mom_pct_change",
            F.when(
                (F.col("prev_month").isNotNull()) & (F.col("prev_month") > 0),
                ((F.col("trip_count") - F.col("prev_month")).cast("double") / F.col("prev_month")) * F.lit(100.0),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "yoy_pct_change",
            F.when(
                (F.col("prev_year").isNotNull()) & (F.col("prev_year") > 0),
                ((F.col("trip_count") - F.col("prev_year")).cast("double") / F.col("prev_year")) * F.lit(100.0),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn("city", F.lit(city))
        .select("city", "year_month", "trip_count", "mom_pct_change", "yoy_pct_change")
    )


def _rider_behavior_segments(spark: SparkSession, city: str) -> DataFrame:
    trips = (
        spark.table(SILVER_TRIPS)
        .where(F.col("city") == city)
        .where(F.col("rider_sk").isNotNull())
        .select("rider_sk", "started_at", "trip_duration_minutes")
    )
    riders = (
        spark.table(SILVER_RIDERS)
        .where(F.col("home_city") == city)
        .select("rider_sk", "rider_type")
    )

    enriched = (
        trips.join(F.broadcast(riders), "rider_sk", "inner")
        .withColumn("weekday", F.dayofweek("started_at").between(2, 6))
        .withColumn("hour", F.hour("started_at"))
        .withColumn("is_am_peak", (F.col("hour") >= AM_PEAK[0]) & (F.col("hour") < AM_PEAK[1]))
        .withColumn("is_pm_peak", (F.col("hour") >= PM_PEAK[0]) & (F.col("hour") < PM_PEAK[1]))
    )

    trip_aggs = enriched.groupBy("rider_type").agg(
        F.count(F.lit(1)).alias("trip_count"),
        F.avg("trip_duration_minutes").alias("avg_trip_duration_minutes"),
        F.countDistinct("rider_sk").alias("active_rider_count"),
        F.avg(F.when(F.col("weekday"), 1.0).otherwise(0.0)).alias("weekday_trip_pct_raw"),
        F.avg(F.when(F.col("is_am_peak"), 1.0).otherwise(0.0)).alias("am_peak_trip_pct_raw"),
        F.avg(F.when(F.col("is_pm_peak"), 1.0).otherwise(0.0)).alias("pm_peak_trip_pct_raw"),
    )

    pool_counts = riders.groupBy("rider_type").agg(F.count(F.lit(1)).alias("rider_count"))

    return (
        trip_aggs.join(pool_counts, "rider_type", "right")
        .na.fill({"trip_count": 0, "avg_trip_duration_minutes": 0.0, "active_rider_count": 0})
        .withColumn(
            "avg_trips_per_rider",
            F.when(F.col("rider_count") > 0, F.col("trip_count").cast("double") / F.col("rider_count")).otherwise(F.lit(0.0)),
        )
        .withColumn("weekday_trip_pct", F.col("weekday_trip_pct_raw") * F.lit(100.0))
        .withColumn("weekend_trip_pct", (F.lit(1.0) - F.col("weekday_trip_pct_raw")) * F.lit(100.0))
        .withColumn("am_peak_trip_pct", F.col("am_peak_trip_pct_raw") * F.lit(100.0))
        .withColumn("pm_peak_trip_pct", F.col("pm_peak_trip_pct_raw") * F.lit(100.0))
        .withColumn("city", F.lit(city))
        .select(
            "city", "rider_type", "rider_count", "trip_count",
            "avg_trip_duration_minutes", "avg_trips_per_rider",
            "weekday_trip_pct", "weekend_trip_pct",
            "am_peak_trip_pct", "pm_peak_trip_pct",
        )
    )


def _electrification_trends(spark: SparkSession, city: str) -> DataFrame:
    monthly = (
        spark.table(SILVER_TRIPS)
        .where(F.col("city") == city)
        .where(F.col("started_at").isNotNull())
        .where(F.col("rideable_type").isNotNull())
        .groupBy(
            F.date_format("started_at", "yyyy-MM").alias("year_month"),
            F.col("rideable_type"),
        )
        .agg(F.count(F.lit(1)).alias("trip_count"))
    )
    total_per_month = (
        monthly.groupBy("year_month").agg(F.sum("trip_count").alias("month_total"))
    )
    return (
        monthly.join(total_per_month, "year_month", "inner")
        .withColumn(
            "share_pct",
            F.when(F.col("month_total") > 0, F.col("trip_count").cast("double") / F.col("month_total") * F.lit(100.0)).otherwise(F.lit(0.0)),
        )
        .withColumn("city", F.lit(city))
        .select("city", "year_month", "rideable_type", "trip_count", "share_pct")
    )


def _seasonal_demand(spark: SparkSession, city: str) -> DataFrame:
    return (
        spark.table(SILVER_TRIPS)
        .where(F.col("city") == city)
        .where(F.col("started_at").isNotNull())
        .groupBy(
            F.year("started_at").alias("year"),
            F.quarter("started_at").alias("quarter"),
        )
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.avg("trip_duration_minutes").alias("avg_duration_minutes"),
            F.avg(F.when(F.col("member_casual") == F.lit("member"), 1.0).otherwise(0.0)).alias("member_share"),
        )
        .withColumn("city", F.lit(city))
        .select("city", "year", "quarter", "trip_count", "avg_duration_minutes", "member_share")
    )


def _operational_efficiency_metrics(spark: SparkSession, city: str) -> DataFrame:
    trips = spark.table(SILVER_TRIPS).where(F.col("city") == city)
    trip_stats = trips.agg(
        F.count(F.lit(1)).alias("total_trips"),
        F.avg("trip_duration_minutes").alias("avg_duration_minutes"),
        F.avg(F.when(F.col("member_casual") == F.lit("member"), 1.0).otherwise(0.0)).alias("member_ratio"),
        F.avg(F.when(F.col("rideable_type") == F.lit("electric_bike"), 1.0).otherwise(0.0)).alias("electric_share"),
    )
    station_count = spark.table(SILVER_STATIONS).where(F.col("city") == city).count()
    rider_count = spark.table(SILVER_RIDERS).where(F.col("home_city") == city).count()

    return (
        trip_stats
        .withColumn("city", F.lit(city))
        .withColumn("station_count", F.lit(station_count).cast("long"))
        .withColumn("rider_count", F.lit(rider_count).cast("long"))
        .withColumn(
            "trips_per_station",
            F.when(F.lit(station_count) > 0, F.col("total_trips").cast("double") / F.lit(station_count)).otherwise(F.lit(0.0)),
        )
        .select(
            "city", "total_trips", "avg_duration_minutes", "trips_per_station",
            "member_ratio", "electric_share", "station_count", "rider_count",
        )
    )


_BUILDERS = {
    "demand_patterns": _demand_patterns,
    "station_utilization": _station_utilization,
    "ridership_growth": _ridership_growth,
    "rider_behavior_segments": _rider_behavior_segments,
    "electrification_trends": _electrification_trends,
    "seasonal_demand": _seasonal_demand,
    "operational_efficiency_metrics": _operational_efficiency_metrics,
}


# --------------------------------------------------------------------------- #
# Manifest helpers (driver-side Spark SQL on ops.gold_manifest).
# --------------------------------------------------------------------------- #

def _current_silver_snapshot_id(spark: SparkSession) -> int:
    row = spark.sql(f"SELECT snapshot_id FROM {SILVER_TRIPS}.refs WHERE name = 'main'").collect()
    if not row:
        raise RuntimeError("silver.trips has no main ref; bronze and silver must be loaded first.")
    return int(row[0]["snapshot_id"])


def _built_partitions(spark: SparkSession, silver_snapshot_id: int) -> set[tuple[str, str]]:
    df = spark.sql(
        f"""
        SELECT gold_table, city
        FROM {MANIFEST}
        WHERE silver_snapshot_id = {silver_snapshot_id}
          AND status = 'success'
        """
    )
    return {(r["gold_table"], r["city"]) for r in df.collect()}


def _append_manifest(
    spark: SparkSession,
    gold_table: str,
    city: str,
    silver_snapshot_id: int,
    status: str,
    rows_written: int,
) -> None:
    import uuid as _uuid
    manifest_id = (_uuid.uuid4().int >> 64) & ((1 << 63) - 1)
    row_df = spark.sql(
        f"""
        SELECT
            CAST({manifest_id} AS BIGINT) AS manifest_id,
            '{gold_table}' AS gold_table,
            '{city}' AS city,
            CAST({silver_snapshot_id} AS BIGINT) AS silver_snapshot_id,
            current_timestamp() AS ts,
            '{status}' AS status,
            CAST({rows_written} AS BIGINT) AS rows_written,
            CAST(0 AS INT) AS retry_count
        """
    )
    row_df.writeTo(MANIFEST).append()


def main(argv: Iterable[str] | None = None) -> int:
    spark = (
        SparkSession.builder
        .appName("gold_aggregate")
        .getOrCreate()
    )

    silver_snapshot_id = _current_silver_snapshot_id(spark)
    already = _built_partitions(spark, silver_snapshot_id)
    print(
        f"GOLD_AGGREGATE_START silver_snapshot_id={silver_snapshot_id} "
        f"already_built={len(already)}"
    )

    for gold_table in GOLD_TABLES:
        builder = _BUILDERS[gold_table]
        full_ident = f"{GOLD}.{gold_table}"
        for city in CITIES:
            if (gold_table, city) in already:
                print(f"GOLD_SKIP table={gold_table} city={city} reason=already_built_for_snapshot")
                continue
            try:
                df = builder(spark, city)
                # overwritePartitions replaces partitions implied by the
                # data in df. Since every row carries city = <city>, only
                # that one partition is touched.
                df.writeTo(full_ident).overwritePartitions()
                # Re-read freshly written rows to capture rows_written
                # without a second compute of the source df.
                written = spark.table(full_ident).where(F.col("city") == city).count()
                _append_manifest(spark, gold_table, city, silver_snapshot_id, "success", written)
                print(f"GOLD_WROTE table={gold_table} city={city} rows={written}")
            except Exception as exc:
                _append_manifest(spark, gold_table, city, silver_snapshot_id, "failed", 0)
                print(f"GOLD_FAILED table={gold_table} city={city} error={exc}", file=sys.stderr)
                raise

    print(f"GOLD_AGGREGATE_DONE silver_snapshot_id={silver_snapshot_id} app_id={spark.sparkContext.applicationId}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
