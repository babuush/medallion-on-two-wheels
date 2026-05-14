"""
DAG 5: gold_aggregate
---------------------
One Spark submit that builds all 7 gold business tables from
silver.trips (plus silver.riders and silver.stations). Partition-level
recompute: ops.gold_manifest gates per (gold_table, city,
silver_snapshot_id) so an unchanged silver snapshot reuses prior gold
partitions.

Task graph:
  setup_gold_tables -> gold_aggregate (Spark, bronze_writers pool)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task

log = logging.getLogger(__name__)

_GOLD_AGGREGATE_JOB = "/opt/spark_jobs/gold_aggregate_job.py"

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
    # Same sizing rationale as silver_transform: single executor fits in
    # the 4 GB spark-worker container once JVM off-heap overhead is
    # counted, and the Iceberg vectorized Arrow reader is disabled to
    # dodge ARM64 + Java 11 native heap corruption.
    "spark.executor.memory": "1500m",
    "spark.executor.cores": "1",
    "spark.cores.max": "1",
    "spark.driver.memory": "1g",
    "spark.sql.shuffle.partitions": "32",
    "spark.sql.iceberg.vectorization.enabled": "false",
}


def _setup_gold_tables() -> None:
    from gold.setup_tables import ensure_gold_tables

    ensure_gold_tables()


def _gold_aggregate() -> dict:
    from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook

    hook = SparkSubmitHook(
        conn_id="spark_default",
        name="gold_aggregate",
        application_args=[],
        jars=_SPARK_JARS,
        conf=_SPARK_CONF,
        verbose=False,
    )
    hook.submit(application=_GOLD_AGGREGATE_JOB)
    log.info("Gold aggregate complete.")
    return {"status": "success"}


@dag(
    dag_id="gold_aggregate",
    description="Build 7 gold business tables from silver.trips with partition-level recompute",
    schedule_interval=None,
    start_date=datetime(2020, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["gold", "spark", "step-6"],
    default_args={
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
    },
)
def gold_aggregate():
    @task
    def setup_gold_tables():
        _setup_gold_tables()

    @task(
        retries=0,
        execution_timeout=timedelta(hours=3),
        pool="bronze_writers",
    )
    def aggregate() -> dict:
        return _gold_aggregate()

    setup_gold_tables() >> aggregate()


dag_instance = gold_aggregate()
