"""
DAG 3: pii_fabrication
----------------------
Generate synthetic riders dimension (silver.riders) per home_city using
Faker, then assign rider_sk to every bronze.trips row via PySpark, writing
the mapping to silver.trip_rider_map.

Task graph:
  setup_pii_tables
    -> gen_riders_{city}            (one per home_city, pyiceberg append)
    -> assign_{source}              (one per source_system, Spark submit)
                                      depends on gen_riders for that source's city

Idempotency:
  - gen_riders skips if ops.pii_manifest has phase=riders_generated success
    for city:<home_city>
  - assign skips inside Spark via left_anti join on existing mappings; the
    DAG-level manifest entry (phase=trips_assigned) records success per source.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

from pii.config import (
    CITY_POOL_SIZE,
    CITY_SK_OFFSET,
    SOURCE_TO_CITY,
    format_rider_type_ranges,
)

log = logging.getLogger(__name__)

_SPARK_JOB_PATH = "/opt/spark_jobs/assign_riders_job.py"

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
    # ARM64 + Iceberg 1.6.0 Arrow vectorized Parquet reader corrupts native heap
    # mid-scan (SIGABRT exit 134). Disable vectorization to use row-based reader.
    "spark.sql.iceberg.vectorization.enabled": "false",
    # Single-executor caps for 4 GB worker container; matches silver_load.
    "spark.executor.memory": "1500m",
    "spark.executor.cores": "1",
    "spark.cores.max": "1",
    "spark.driver.memory": "1g",
}


def _setup_pii_tables() -> None:
    from pii.setup_tables import ensure_pii_tables

    ensure_pii_tables()


def _generate_riders(home_city: str) -> dict:
    from pii.rider_factory import generate_riders_for_city

    return generate_riders_for_city(home_city)


def _assign_riders(source_system: str, city: str) -> dict:
    from common.spark_hook import CapturingSparkSubmitHook, parse_markers
    from pii.manifest import PHASE_ASSIGN, is_phase_done, write_pii_manifest_entry

    if is_phase_done(source_system, PHASE_ASSIGN):
        log.info("[%s] rider assignment already done, skipping Spark submit.", source_system)
        return {"source_system": source_system, "status": "skipped"}

    application_args = [
        "--source-system", source_system,
        "--city", city,
        "--sk-offset", str(CITY_SK_OFFSET[city]),
        "--pool-size", str(CITY_POOL_SIZE[city]),
        "--rider-type-ranges", format_rider_type_ranges(city),
    ]

    hook = CapturingSparkSubmitHook(
        conn_id="spark_default",
        name=f"assign_riders_{source_system}",
        application_args=application_args,
        jars=_SPARK_JARS,
        conf=_SPARK_CONF,
        verbose=False,
        capture_prefixes=("ASSIGN_RIDERS_RESULT",),
    )

    try:
        hook.submit(application=_SPARK_JOB_PATH)
    except Exception:
        write_pii_manifest_entry(
            source_system=source_system,
            phase=PHASE_ASSIGN,
            status="failed",
            row_count=0,
        )
        raise

    markers = parse_markers(hook.captured, "ASSIGN_RIDERS_RESULT")
    row_count = int(markers[0].get("rows", "0")) if markers else 0

    write_pii_manifest_entry(
        source_system=source_system,
        phase=PHASE_ASSIGN,
        status="success",
        row_count=row_count,
    )
    log.info("[%s] rider assignment complete (rows=%d).", source_system, row_count)
    return {"source_system": source_system, "status": "success", "rows": row_count}


@dag(
    dag_id="pii_fabrication",
    description="Generate synthetic riders dim and assign rider_sk to bronze trips",
    schedule_interval=None,
    start_date=datetime(2020, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["pii", "silver", "step-4"],
    default_args={
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
    },
)
def pii_fabrication():
    @task
    def setup_pii_tables():
        _setup_pii_tables()

    @task(
        retries=0,
        execution_timeout=timedelta(minutes=15),
        # Serialize across home_cities to avoid pyiceberg commit conflicts
        # on silver.riders. With 5 parallel writers the in-table retry loop
        # exhausts within the 5 minute window; pool=1 keeps it linear.
        pool="bronze_writers",
    )
    def gen_riders(home_city: str) -> dict:
        return _generate_riders(home_city)

    @task(
        retries=0,
        execution_timeout=timedelta(hours=2),
        pool="bronze_writers",
    )
    def assign_riders(source_system: str, city: str) -> dict:
        return _assign_riders(source_system, city)

    setup = setup_pii_tables()

    # Triggers silver_transform once all assign_* tasks settle. ALL_DONE
    # so a single failed source doesn't block silver loading the rest.
    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver_transform",
        trigger_dag_id="silver_transform",
        wait_for_completion=False,
        reset_dag_run=False,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Generate riders per home_city (5 cities). Keep a handle per city so
    # the matching source's Spark assign step can wait on its specific pool.
    city_tasks: dict[str, object] = {}
    for home_city in CITY_POOL_SIZE:
        t = gen_riders.override(task_id=f"gen_riders_{home_city}")(home_city)
        setup >> t
        city_tasks[home_city] = t

    # Assign step per source. Depends on its city's gen_riders completing.
    assign_tasks = []
    for source_system, city in SOURCE_TO_CITY.items():
        a = assign_riders.override(task_id=f"assign_{source_system}")(source_system, city)
        city_tasks[city] >> a
        assign_tasks.append(a)

    assign_tasks >> trigger_silver


dag_instance = pii_fabrication()
