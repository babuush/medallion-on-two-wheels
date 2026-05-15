"""
DAG: bronze_backfill
--------------------
One-shot manual DAG: backfills row_count in ops.bronze_manifest for
entries written before CapturingSparkSubmitHook existed (pre-Step-7
runs where row_count = 0).

Trigger manually once after deployment. Idempotent: entries already
holding a non-zero row_count are left unchanged.

Task graph:
  run_backfill
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task

from common.spark_hook import CapturingSparkSubmitHook, parse_markers

_BACKFILL_JOB = "/opt/spark_jobs/bronze_backfill_job.py"

_SPARK_JARS = ",".join(
    [
        "/opt/spark_jars/iceberg-spark-runtime-3.5_2.12-1.6.0.jar",
        "/opt/spark_jars/iceberg-aws-bundle-1.6.0.jar",
        "/opt/spark_jars/hadoop-aws-3.3.4.jar",
        "/opt/spark_jars/aws-java-sdk-bundle-1.12.262.jar",
    ]
)

_SPARK_CONF = {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lakehouse.type": "rest",
    "spark.sql.catalog.lakehouse.uri": "http://iceberg-rest:8181",
    "spark.sql.catalog.lakehouse.warehouse": "s3://lakehouse/",
    "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.lakehouse.s3.endpoint": "http://minio:9000",
    "spark.sql.catalog.lakehouse.s3.path-style-access": "true",
    "spark.sql.catalog.lakehouse.client.region": "us-east-1",
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
    "spark.executor.memory": "1500m",
    "spark.executor.cores": "1",
    "spark.cores.max": "1",
    "spark.driver.memory": "1g",
    "spark.sql.shuffle.partitions": "8",
    "spark.sql.iceberg.vectorization.enabled": "false",
}


@dag(
    dag_id="bronze_backfill",
    description="One-shot: backfill row_count in ops.bronze_manifest for pre-Step-7 entries",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", "bronze", "one-shot"],
    default_args={
        "retries": 0,
        "execution_timeout": timedelta(hours=2),
    },
)
def bronze_backfill():
    @task(
        execution_timeout=timedelta(hours=2),
        pool="bronze_writers",
    )
    def run_backfill() -> dict:
        hook = CapturingSparkSubmitHook(
            conn_id="spark_default",
            name="bronze_backfill_row_counts",
            application_args=[],
            jars=_SPARK_JARS,
            conf=_SPARK_CONF,
            verbose=False,
            capture_prefixes=("BRONZE_BACKFILL_RESULT",),
        )
        hook.submit(application=_BACKFILL_JOB)

        markers = parse_markers(hook.captured, "BRONZE_BACKFILL_RESULT")
        if markers:
            entries_fixed = int(markers[0].get("entries_fixed", "0"))
            remaining_zero = int(markers[0].get("remaining_zero", "0"))
        else:
            entries_fixed = remaining_zero = -1

        return {
            "status": "success",
            "entries_fixed": entries_fixed,
            "remaining_zero": remaining_zero,
        }

    run_backfill()


dag_instance = bronze_backfill()
