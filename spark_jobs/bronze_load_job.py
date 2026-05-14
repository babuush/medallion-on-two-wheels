"""
Bronze load PySpark job.

Reads one raw CSV from MinIO (raw bucket), preserves every source column
as STRING, derives two typed timestamp helpers for partitioning, stamps
four metadata columns, and appends to lakehouse.bronze.trips.

The Iceberg REST catalog "lakehouse" and the S3A endpoint are configured
in /opt/spark/conf/spark-defaults.conf, so this job needs no extra Spark
config. Submitted via Airflow's SparkSubmitOperator with --files / args.

Usage:
    spark-submit /opt/spark_jobs/bronze_load_job.py \
        --source-system citibike_nyc \
        --source-file 202401-citibike-tripdata.csv \
        --minio-path s3a://raw/citibike_nyc/202401-citibike-tripdata.csv \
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
    p.add_argument("--source-file", required=True)
    p.add_argument("--minio-path", required=True, help="s3a://raw/<prefix>/<file>")
    p.add_argument("--city", required=True)
    p.add_argument("--operator", required=True)
    return p.parse_args()


def main() -> int:
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName(f"bronze_load_{args.source_system}_{args.source_file}")
        .getOrCreate()
    )

    schema = StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS])

    raw = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(args.minio_path)
    )

    bronze = (
        raw
        .withColumnRenamed("started_at", "started_at_raw")
        .withColumnRenamed("ended_at", "ended_at_raw")
        # Typed helpers for partitioning only. Failing parses become NULL,
        # raw values stay intact in *_raw for replayability.
        .withColumn(
            "started_at_ts",
            F.to_timestamp(F.col("started_at_raw")),
        )
        .withColumn(
            "ended_at_ts",
            F.to_timestamp(F.col("ended_at_raw")),
        )
        .withColumn("city", F.lit(args.city))
        .withColumn("operator", F.lit(args.operator))
        .withColumn("source_file", F.lit(args.source_file))
        .withColumn("ingestion_timestamp", F.current_timestamp())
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

    row_count = bronze.count()
    bronze.writeTo(BRONZE_TABLE).append()

    # stdout marker the DAG can scrape if needed.
    print(f"BRONZE_LOAD_RESULT source_file={args.source_file} rows={row_count} app_id={spark.sparkContext.applicationId}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
