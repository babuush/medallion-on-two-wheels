"""
One-shot backfill: set row_count in ops.bronze_manifest for entries that
were written before CapturingSparkSubmitHook existed (pre-Step-7 runs
where row_count = 0).

Reads bronze.trips grouped by source_file, counts rows, joins onto the
manifest, updates row_count where currently 0, then overwrites the whole
manifest. Idempotent: entries already holding a non-zero row_count keep
their value.

Usage (run from Airflow container or docker exec on airflow-webserver):
    spark-submit \\
      --master spark://spark-master:7077 \\
      --jars /opt/spark_jars/iceberg-spark-runtime-3.5_2.12-1.6.0.jar,... \\
      --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \\
      --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \\
      --conf spark.sql.catalog.lakehouse.type=rest \\
      --conf spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181 \\
      --conf spark.sql.catalog.lakehouse.warehouse=s3://lakehouse/ \\
      --conf spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO \\
      --conf spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000 \\
      --conf spark.sql.catalog.lakehouse.s3.path-style-access=true \\
      --conf spark.sql.iceberg.vectorization.enabled=false \\
      /opt/spark_jobs/bronze_backfill_job.py
"""
from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_TABLE = "lakehouse.bronze.trips"
MANIFEST_TABLE = "lakehouse.ops.bronze_manifest"


def main() -> int:
    spark = SparkSession.builder.appName("bronze_backfill_row_counts").getOrCreate()

    file_counts = (
        spark.table(BRONZE_TABLE)
        .groupBy("source_file")
        .agg(F.count(F.lit(1)).alias("actual_count"))
    )

    manifest = spark.table(MANIFEST_TABLE)

    updated = (
        manifest
        .join(file_counts, "source_file", "left")
        .withColumn(
            "row_count",
            F.when(
                F.col("row_count") == 0,
                F.coalesce(F.col("actual_count"), F.lit(0).cast("long")),
            ).otherwise(F.col("row_count")),
        )
        .drop("actual_count")
        .select(
            "manifest_id", "source_system", "source_file", "minio_path",
            "load_timestamp", "processing_status", "retry_count",
            "row_count", "spark_app_id",
        )
    )

    n_before = manifest.filter(F.col("row_count") == 0).count()
    updated.writeTo(MANIFEST_TABLE).overwrite(F.lit(True))
    n_after = spark.table(MANIFEST_TABLE).filter(F.col("row_count") == 0).count()

    print(
        f"BRONZE_BACKFILL_RESULT "
        f"entries_fixed={n_before - n_after} remaining_zero={n_after} "
        f"app_id={spark.sparkContext.applicationId}"
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
