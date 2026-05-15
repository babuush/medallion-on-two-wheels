"""
Bronze load PySpark job (batched).

Reads ONE OR MANY raw CSVs from MinIO for a single source in a single Spark
session, preserves every source column as STRING, derives two typed
timestamp helpers for partitioning, stamps four metadata columns, and
appends to lakehouse.bronze.trips.

Batched on purpose: each spark-submit pays a 30 to 60 second cold start
(JVM, Iceberg catalog, AWS SDK), so amortising one submit across all
unloaded files for a source cuts total wall time roughly N times. The
DAG passes a comma-separated list of MinIO paths and a parallel list of
source filenames so the Spark side can stamp source_file per row.

Usage:
    spark-submit /opt/spark_jobs/bronze_load_job.py \
        --source-system citibike_nyc \
        --source-files 202401-citibike-tripdata_1.csv,202401-citibike-tripdata_2.csv \
        --minio-paths s3a://raw/citibike_nyc/2024/2024-01/202401-citibike-tripdata_1.csv,... \
        --city nyc \
        --operator citibike
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Source CSV header order from the unified bike-share schema.
# All columns read as STRING to preserve raw fidelity in Bronze.
SOURCE_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
]

BRONZE_TABLE = "lakehouse.bronze.trips"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--source-system", required=True)
    p.add_argument(
        "--source-files",
        required=True,
        help="Comma-separated CSV filenames in source order (parallel to --minio-paths)",
    )
    p.add_argument(
        "--minio-paths",
        required=True,
        help="Comma-separated s3a:// paths (parallel to --source-files)",
    )
    p.add_argument("--city", required=True)
    p.add_argument("--operator", required=True)
    return p.parse_args()


def main() -> int:
    args = parse_args()
    minio_paths = args.minio_paths.split(",")
    source_files = args.source_files.split(",")
    if len(minio_paths) != len(source_files):
        print(
            f"--source-files count ({len(source_files)}) != --minio-paths count ({len(minio_paths)})",
            file=sys.stderr,
        )
        return 2

    spark = (
        SparkSession.builder
        .appName(f"bronze_load_{args.source_system}_{len(source_files)}files")
        .getOrCreate()
    )

    schema = StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS])

    # Read all CSVs in one DataFrame. Spark's input_file_name() exposes the
    # full path per row, which we map back to source_file via basename so the
    # bronze row carries the correct provenance.
    raw = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(minio_paths)
        .withColumn("_input_path", F.input_file_name())
    )

    bronze = (
        raw
        .withColumnRenamed("started_at", "started_at_raw")
        .withColumnRenamed("ended_at", "ended_at_raw")
        .withColumn("started_at_ts", F.to_timestamp(F.col("started_at_raw")))
        .withColumn("ended_at_ts", F.to_timestamp(F.col("ended_at_raw")))
        .withColumn("city", F.lit(args.city))
        .withColumn("operator", F.lit(args.operator))
        # Derive source_file from the input path basename (strip any URI prefix).
        .withColumn("source_file", F.regexp_extract(F.col("_input_path"), r".*/([^/]+)$", 1))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .drop("_input_path")
        .select(
            "ride_id",
            "rideable_type",
            "started_at_raw",
            "started_at_ts",
            "ended_at_raw",
            "ended_at_ts",
            "start_station_name",
            "start_station_id",
            "end_station_name",
            "end_station_id",
            "start_lat",
            "start_lng",
            "end_lat",
            "end_lng",
            "member_casual",
            "city",
            "operator",
            "source_file",
            "ingestion_timestamp",
        )
    )

    # Per-file row counts so the DAG can write accurate manifest entries.
    counts = (
        bronze.groupBy("source_file").count().collect()
    )
    by_file = {row["source_file"]: row["count"] for row in counts}

    # Repartition by source_file before writing so Iceberg gets one writer
    # task per file instead of funneling all rows into 1-2 writers.
    # On a single-core executor every partition runs sequentially, bounding
    # peak heap to one file's data at a time.
    num_partitions = max(8, len(source_files))
    bronze.repartition(num_partitions, F.col("source_file")).writeTo(BRONZE_TABLE).append()

    # stdout markers, one per file, the DAG parses to write per-file manifest entries.
    for f in source_files:
        print(f"BRONZE_LOAD_RESULT source_file={f} rows={by_file.get(f, 0)} app_id={spark.sparkContext.applicationId}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
