"""
DAG 6: iceberg_maintenance
--------------------------
Weekly Iceberg housekeeping: compact small files, expire old snapshots,
and remove orphan files across all lakehouse tables.

Runs via SparkSubmitOperator (reuses the same Spark conf as silver/gold).
Schedule: weekly on Sunday at 02:00 UTC, outside normal pipeline windows.

Task graph:
  run_maintenance
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task

from common.spark_hook import CapturingSparkSubmitHook

_MAINTENANCE_JOB = "/opt/spark_jobs/iceberg_maintenance_job.py"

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


def _run_maintenance() -> dict:
    from common.spark_hook import parse_markers

    hook = CapturingSparkSubmitHook(
        conn_id="spark_default",
        name="iceberg_maintenance",
        application_args=[],
        jars=_SPARK_JARS,
        conf=_SPARK_CONF,
        verbose=False,
        capture_prefixes=("MAINTENANCE_RESULT",),
    )
    hook.submit(application=_MAINTENANCE_JOB)

    markers = parse_markers(hook.captured, "MAINTENANCE_RESULT")
    if markers:
        tables_compacted = int(markers[0].get("tables_compacted", "0"))
        snapshots_expired = int(markers[0].get("snapshots_expired", "0"))
        orphans_removed = int(markers[0].get("orphans_removed", "0"))
    else:
        tables_compacted = snapshots_expired = orphans_removed = 0

    return {
        "status": "success",
        "tables_compacted": tables_compacted,
        "snapshots_expired": snapshots_expired,
        "orphans_removed": orphans_removed,
    }


@dag(
    dag_id="iceberg_maintenance",
    description="Weekly Iceberg housekeeping: compact files, expire snapshots, remove orphans",
    schedule_interval="0 2 * * 0",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", "iceberg", "step-9"],
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(hours=4),
    },
)
def iceberg_maintenance():
    @task(
        retries=1,
        execution_timeout=timedelta(hours=4),
        pool="bronze_writers",
    )
    def run_maintenance() -> dict:
        return _run_maintenance()

    run_maintenance()


dag_instance = iceberg_maintenance()
