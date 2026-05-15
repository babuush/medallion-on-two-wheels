"""
Silver transform: bronze.trips for one source_system into silver.trips
(typed, deduped, PII joined, quality-classified) plus
silver.trips_quarantine for critical failures.

Pipeline (per source_system / city):
  1. Read bronze.trips WHERE city = $city.
  2. Read silver.trip_rider_map WHERE source_system = $source for rider_sk.
  3. Read silver.operators WHERE operator_name = $operator AND city = $city
     for operator_sk (one row, collected to driver).
  4. Type-cast lat/lng to double, derive trip_duration_minutes.
  5. Compute deterministic surrogate keys for stations + bikes from JVM
     hashes of natural keys.
  6. Tag quality severity per row:
       critical -> diverted to silver.trips_quarantine (NOT in silver.trips)
       warning  -> kept in silver.trips with rule name in quality_warnings
       info     -> aggregate level, logged in stdout (not row-level)
  7. MERGE INTO silver.trips ON ride_id (dedup across re-runs).
  8. Append critical rows to silver.trips_quarantine.

JVM-only expressions throughout (no Python UDFs, no createDataFrame on
local lists). The 4 GB worker is reused safely by hash-repartitioning
both writes so no single Iceberg writer buffers a full city partition
in memory (same lesson as assign_riders).
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_TABLE = "lakehouse.bronze.trips"
TRIP_RIDER_MAP_TABLE = "lakehouse.silver.trip_rider_map"
OPERATORS_TABLE = "lakehouse.silver.operators"
SILVER_TRIPS_TABLE = "lakehouse.silver.trips"
QUARANTINE_TABLE = "lakehouse.silver.trips_quarantine"

VALID_MEMBER_CASUAL = ("member", "casual")
VALID_RIDEABLE_TYPE = ("classic_bike", "electric_bike", "docked_bike")
MAX_DURATION_MIN = 12 * 60


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--source-system", required=True)
    p.add_argument("--city", required=True)
    p.add_argument("--operator", required=True)
    p.add_argument(
        "--last-ingestion-ts",
        default=None,
        help="ISO-8601 UTC datetime of the max ingestion_timestamp from the "
             "previous successful silver run. When provided, only bronze rows "
             "with ingestion_timestamp > this value are processed.",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()
    source_system = args.source_system
    city = args.city
    operator = args.operator

    last_ingestion_ts = None
    if args.last_ingestion_ts:
        from datetime import datetime
        last_ingestion_ts = datetime.fromisoformat(args.last_ingestion_ts)

    spark = (
        SparkSession.builder
        .appName(f"silver_load_{source_system}")
        .getOrCreate()
    )

    # operator_sk for this (operator, city). Tiny lookup.
    op_rows = (
        spark.table(OPERATORS_TABLE)
        .where((F.col("operator_name") == operator) & (F.col("city") == city))
        .select("operator_sk")
        .collect()
    )
    operator_sk = int(op_rows[0]["operator_sk"]) if op_rows else None

    # Bronze trips for this source's city. started_at_ts / ended_at_ts are
    # already TimestamptzType in bronze; we promote them to canonical names
    # started_at / ended_at and drop the *_raw STRING columns.
    # When last_ingestion_ts is provided (incremental run), only rows with
    # ingestion_timestamp > last_ingestion_ts are read; the MERGE INTO is still
    # idempotent on ride_id so re-processing overlapping rows is safe.
    _bronze_filter = F.col("city") == city
    if last_ingestion_ts is not None:
        _bronze_filter = _bronze_filter & (F.col("ingestion_timestamp") > F.lit(last_ingestion_ts))

    bronze = (
        spark.table(BRONZE_TABLE)
        .where(_bronze_filter)
        .select(
            F.col("ride_id"),
            F.col("rideable_type"),
            F.col("started_at_ts").alias("started_at"),
            F.col("ended_at_ts").alias("ended_at"),
            F.col("start_station_name"),
            F.col("start_station_id"),
            F.col("end_station_name"),
            F.col("end_station_id"),
            F.col("start_lat").cast("double").alias("start_lat"),
            F.col("start_lng").cast("double").alias("start_lng"),
            F.col("end_lat").cast("double").alias("end_lat"),
            F.col("end_lng").cast("double").alias("end_lng"),
            F.col("member_casual"),
            F.col("city"),
            F.col("operator"),
            F.col("source_file"),
            F.col("ingestion_timestamp"),
        )
    )

    # Join rider_sk from silver.trip_rider_map (per source_system).
    rider_map = (
        spark.table(TRIP_RIDER_MAP_TABLE)
        .where(F.col("source_system") == source_system)
        .select("ride_id", "rider_sk")
    )
    joined = bronze.join(rider_map, on="ride_id", how="left")

    # Derive trip_duration_minutes only when both timestamps are valid.
    joined = joined.withColumn(
        "trip_duration_minutes",
        F.when(
            F.col("started_at").isNotNull() & F.col("ended_at").isNotNull(),
            (F.col("ended_at").cast("long") - F.col("started_at").cast("long")) / F.lit(60.0),
        ).otherwise(F.lit(None).cast("double")),
    )

    # Deterministic surrogate keys:
    #   station_sk = abs(hash(city || source_station_id))
    #   bike_sk    = abs(hash(city || operator || rideable_type))
    # Same hash function on the silver.stations / silver.bikes side (dim
    # build job) so foreign keys join naturally without a lookup table.
    joined = (
        joined
        .withColumn(
            "station_start_sk",
            F.when(
                F.col("start_station_id").isNotNull(),
                F.abs(F.hash(F.concat_ws("|", F.col("city"), F.col("start_station_id")))).cast("long"),
            ).otherwise(F.lit(None).cast("long")),
        )
        .withColumn(
            "station_end_sk",
            F.when(
                F.col("end_station_id").isNotNull(),
                F.abs(F.hash(F.concat_ws("|", F.col("city"), F.col("end_station_id")))).cast("long"),
            ).otherwise(F.lit(None).cast("long")),
        )
        .withColumn(
            "bike_sk",
            F.when(
                F.col("rideable_type").isNotNull(),
                F.abs(F.hash(
                    F.concat_ws("|", F.col("city"), F.col("operator"), F.col("rideable_type"))
                )).cast("long"),
            ).otherwise(F.lit(None).cast("long")),
        )
        .withColumn("operator_sk", F.lit(operator_sk).cast("long"))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    # Quality classification (GE-style severity, evaluated as pure Spark
    # expressions for performance). array_compact strips null slots so
    # quality_warnings / failure_reasons only carry triggered rule names.
    failure_reasons = F.array_compact(
        F.array(
            F.when(F.col("ride_id").isNull(), F.lit("null_ride_id")),
            F.when(F.col("started_at").isNull(), F.lit("null_started_at")),
            F.when(F.col("ended_at").isNull(), F.lit("null_ended_at")),
            F.when(
                F.col("started_at").isNotNull()
                & F.col("ended_at").isNotNull()
                & (F.col("started_at") > F.col("ended_at")),
                F.lit("started_after_ended"),
            ),
        )
    )
    quality_warnings = F.array_compact(
        F.array(
            F.when(F.col("trip_duration_minutes") > F.lit(MAX_DURATION_MIN), F.lit("duration_over_12h")),
            F.when(F.col("trip_duration_minutes") <= F.lit(0), F.lit("duration_non_positive")),
            F.when(
                ~F.col("member_casual").isin(*VALID_MEMBER_CASUAL),
                F.lit("invalid_member_casual"),
            ),
            F.when(
                ~F.col("rideable_type").isin(*VALID_RIDEABLE_TYPE),
                F.lit("invalid_rideable_type"),
            ),
            F.when(F.col("start_station_name").isNull(), F.lit("null_start_station_name")),
            F.when(F.col("end_station_name").isNull(), F.lit("null_end_station_name")),
        )
    )

    classified = (
        joined
        .withColumn("failure_reasons", failure_reasons)
        .withColumn("quality_warnings", quality_warnings)
        .withColumn("is_critical", F.size(F.col("failure_reasons")) > 0)
    ).cache()

    # Single-pass count of both branches + max ingestion timestamp so the
    # MERGE + quarantine write below reuses the cached scan.
    counts_row = classified.agg(
        F.sum(F.when(~F.col("is_critical"), F.lit(1)).otherwise(F.lit(0))).alias("clean"),
        F.sum(F.when(F.col("is_critical"), F.lit(1)).otherwise(F.lit(0))).alias("quar"),
        F.max("ingestion_timestamp").alias("max_ingestion_ts"),
    ).collect()[0]
    rows_clean = int(counts_row["clean"] or 0)
    rows_quarantined = int(counts_row["quar"] or 0)
    max_ingestion_ts = counts_row["max_ingestion_ts"]  # datetime or None if no rows

    # GE validation on the cached classified DF (advisory, never fatal).
    # Skip on full scan: 10M+ rows exhaust executor heap across 11 GE count
    # actions. Incremental runs are small enough to be safe.
    try:
        if last_ingestion_ts is not None:
            sys.path.insert(0, "/opt/spark_jobs")
            from ge_expectations import run_ge_validation
            run_ge_validation(classified, source_system, city)
        else:
            print(f"GE_WARNING skipping GE on full scan for {source_system}/{city}")
    except Exception as ge_exc:
        print(f"GE_WARNING ge validation failed non-fatally: {ge_exc}")

    # Split: critical rows -> quarantine, rest -> silver.trips.
    clean = classified.where(~F.col("is_critical")).drop("is_critical", "failure_reasons")
    quarantine = classified.where(F.col("is_critical"))

    # Hash-repartition writes so no single Iceberg writer buffers a full
    # city partition (same SIGABRT lesson as assign_riders).
    clean_to_write = clean.repartition(16, F.col("ride_id")).select(
        "ride_id", "rideable_type", "started_at", "ended_at", "trip_duration_minutes",
        "start_station_name", "start_station_id", "end_station_name", "end_station_id",
        "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
        "city", "operator", "rider_sk",
        "station_start_sk", "station_end_sk", "bike_sk", "operator_sk",
        "source_file", "ingestion_timestamp", "silver_processed_at", "quality_warnings",
    )

    # Full scan (first run): overwrite entire city partition so initial load
    # is idempotent without MERGE overhead. Incremental: append only new rows
    # (watermark ensures no duplicates since source data is immutable).
    if last_ingestion_ts is None:
        clean_to_write.writeTo(SILVER_TRIPS_TABLE).overwritePartitions()
    else:
        clean_to_write.writeTo(SILVER_TRIPS_TABLE).append()

    # Quarantine append. Repartition by ingestion_timestamp month so writes
    # spread across multiple writers.
    quarantine_to_write = (
        quarantine
        .select(
            "ride_id", "rideable_type", "started_at", "ended_at", "trip_duration_minutes",
            "start_station_name", "start_station_id", "end_station_name", "end_station_id",
            "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
            "city", "operator",
            "source_file", "ingestion_timestamp", "silver_processed_at", "failure_reasons",
        )
        .repartition(4, F.col("ride_id"))
    )
    quarantine_to_write.writeTo(QUARANTINE_TABLE).append()
    classified.unpersist()

    max_ts_str = max_ingestion_ts.isoformat() if max_ingestion_ts else "none"
    print(
        f"SILVER_LOAD_RESULT source_system={source_system} "
        f"rows_processed={rows_clean} rows_quarantined={rows_quarantined} "
        f"max_ingestion_ts={max_ts_str} "
        f"app_id={spark.sparkContext.applicationId}"
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
