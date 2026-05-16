"""
DAG 4: silver_transform
-----------------------
For each source_system, Spark-MERGE bronze.trips into silver.trips with
inline quality gate (critical -> silver.trips_quarantine, warning ->
quality_warnings column, info -> stdout). Then one Spark submit covering
all cities builds silver.stations and silver.bikes. silver.operators is
seeded statically via pyiceberg before any source runs.

Task graph:
  setup_silver_tables
    -> seed_operators
    -> silver_load_{source}          (5 sources, serialized through
                                       bronze_writers pool=1)
    -> build_dimensions              (after all silver_loads complete)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

from bronze.config import SOURCE_METADATA

log = logging.getLogger(__name__)

_DBT_DIR = "/opt/dbt"
_DBT_FLAGS = f"--profiles-dir {_DBT_DIR} --project-dir {_DBT_DIR} --no-use-colors"

# dbt session mode launches PySpark via pure-Python builder.getOrCreate().
# Driver-side JARs and the catalog/extension configs must be applied at JVM
# startup. Configs set later via builder.config() are silently ignored for
# spark_catalog routing. PYSPARK_SUBMIT_ARGS is the only injection point.
# Routes spark_catalog through Iceberg SparkSessionCatalog backed by REST
# so unqualified silver.X / gold.X refs resolve to the lakehouse backend.
_DBT_ENV = {
    "PYSPARK_SUBMIT_ARGS": (
        "--jars /opt/spark_jars/iceberg-spark-runtime-3.5_2.12-1.6.0.jar,"
        "/opt/spark_jars/iceberg-aws-bundle-1.6.0.jar,"
        "/opt/spark_jars/hadoop-aws-3.3.4.jar,"
        "/opt/spark_jars/aws-java-sdk-bundle-1.12.262.jar "
        "--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
        "--conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkSessionCatalog "
        "--conf spark.sql.catalog.spark_catalog.type=rest "
        "--conf spark.sql.catalog.spark_catalog.uri=http://iceberg-rest:8181 "
        "--conf spark.sql.catalog.spark_catalog.warehouse=s3://lakehouse/ "
        "--conf spark.sql.catalog.spark_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO "
        "--conf spark.sql.catalog.spark_catalog.s3.endpoint=http://minio:9000 "
        "--conf spark.sql.catalog.spark_catalog.s3.path-style-access=true "
        "--conf spark.sql.catalog.spark_catalog.client.region=us-east-1 "
        "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 "
        "--conf spark.hadoop.fs.s3a.path.style.access=true "
        "--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem "
        "--conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider "
        "--conf spark.sql.iceberg.vectorization.enabled=false "
        "pyspark-shell"
    )
}

_SILVER_LOAD_JOB = "/opt/spark_jobs/silver_load_job.py"
_SILVER_DIMENSIONS_JOB = "/opt/spark_jobs/silver_dimensions_job.py"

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
    # Airflow's spark-submit reads conf from this dict, not from the cluster's
    # spark-defaults.conf, so the 3g executor memory there was being ignored
    # and executors launched with the JVM default -Xmx1024M and SIGABRTed
    # under MERGE INTO load. Pin executor + driver memory explicitly here.
    #
    # Sizing: spark-worker container caps SPARK_WORKER_MEMORY=4g, but each
    # JVM also consumes ~30 to 50 percent off-heap (compressed class space,
    # direct buffers, GC overhead, S3 client buffers). Two 2g executors
    # therefore peak around 5 to 6g and Docker Desktop kills them with
    # SIGABRT (exit 134). Capping to a single 1.5g executor stays under
    # the worker container's actual budget.
    "spark.executor.memory": "1500m",
    "spark.executor.cores": "1",
    "spark.cores.max": "1",
    "spark.driver.memory": "2g",
    "spark.driver.maxResultSize": "1g",
    "spark.sql.shuffle.partitions": "32",
    # Disable Iceberg vectorized Parquet reader. On ARM64 + Java 11 (the
    # apache/spark:3.5.4 worker image) the Arrow-backed reader corrupts
    # native heap mid-scan: "munmap_chunk(): invalid pointer / double
    # free or corruption (out)" right after the zstd decompressor warms
    # up. Row-by-row read is slower but stable. Driver Java is 17 in the
    # airflow image and worker Java is 11, which may also contribute.
    "spark.sql.iceberg.vectorization.enabled": "false",
}


def _setup_silver_tables() -> None:
    from silver.setup_tables import ensure_silver_tables

    ensure_silver_tables()


def _seed_operators() -> dict:
    from silver.seed_operators import seed_operators

    return seed_operators()


def _silver_load(source_system: str, city: str, operator: str) -> dict:
    from datetime import datetime
    from common.spark_hook import CapturingSparkSubmitHook, parse_markers
    from silver.manifest import (
        get_last_ingestion_timestamp,
        has_new_bronze_data,
        write_silver_manifest_entry,
    )

    last_ts = get_last_ingestion_timestamp(source_system)

    if last_ts is not None and not has_new_bronze_data(source_system, last_ts):
        log.info(
            "[%s] No new bronze data since %s, skipping Spark submit.",
            source_system, last_ts.isoformat(),
        )
        return {"source_system": source_system, "status": "skipped"}

    application_args = [
        "--source-system", source_system,
        "--city", city,
        "--operator", operator,
    ]
    if last_ts is not None:
        application_args += ["--last-ingestion-ts", last_ts.isoformat()]

    hook = CapturingSparkSubmitHook(
        conn_id="spark_default",
        name=f"silver_load_{source_system}",
        application_args=application_args,
        jars=_SPARK_JARS,
        conf=_SPARK_CONF,
        verbose=False,
        capture_prefixes=("SILVER_LOAD_RESULT",),
    )

    try:
        hook.submit(application=_SILVER_LOAD_JOB)
    except Exception:
        write_silver_manifest_entry(
            source_system=source_system,
            target_table="trips",
            status="failed",
        )
        raise

    markers = parse_markers(hook.captured, "SILVER_LOAD_RESULT")
    if markers:
        rows_processed = int(markers[0].get("rows_processed", "0"))
        rows_quarantined = int(markers[0].get("rows_quarantined", "0"))
        max_ts_str = markers[0].get("max_ingestion_ts", "none")
        max_ingestion_ts = (
            datetime.fromisoformat(max_ts_str) if max_ts_str != "none" else None
        )
    else:
        rows_processed = 0
        rows_quarantined = 0
        max_ingestion_ts = None

    write_silver_manifest_entry(
        source_system=source_system,
        target_table="trips",
        status="success",
        rows_processed=rows_processed,
        rows_quarantined=rows_quarantined,
        max_ingestion_timestamp=max_ingestion_ts,
    )
    log.info(
        "[%s] silver.trips MERGE complete (clean=%d, quarantined=%d, max_ts=%s).",
        source_system, rows_processed, rows_quarantined,
        max_ingestion_ts.isoformat() if max_ingestion_ts else "none",
    )
    return {
        "source_system": source_system,
        "status": "success",
        "rows_processed": rows_processed,
        "rows_quarantined": rows_quarantined,
    }


def _build_dimensions() -> dict:
    from common.spark_hook import CapturingSparkSubmitHook, parse_markers
    from silver.manifest import write_silver_manifest_entry

    hook = CapturingSparkSubmitHook(
        conn_id="spark_default",
        name="silver_dimensions",
        application_args=[],
        jars=_SPARK_JARS,
        conf=_SPARK_CONF,
        verbose=False,
        capture_prefixes=("SILVER_DIMENSIONS_RESULT",),
    )

    try:
        hook.submit(application=_SILVER_DIMENSIONS_JOB)
    except Exception:
        write_silver_manifest_entry(
            source_system="_all",
            target_table="dimensions",
            status="failed",
        )
        raise

    markers = parse_markers(hook.captured, "SILVER_DIMENSIONS_RESULT")
    stations_rows = int(markers[0].get("stations", "0")) if markers else 0
    bikes_rows = int(markers[0].get("bikes", "0")) if markers else 0
    total = stations_rows + bikes_rows

    write_silver_manifest_entry(
        source_system="_all",
        target_table="dimensions",
        status="success",
        rows_processed=total,
    )
    log.info(
        "Silver dimensions build complete (stations=%d, bikes=%d).",
        stations_rows, bikes_rows,
    )
    return {"status": "success", "stations_rows": stations_rows, "bikes_rows": bikes_rows}


@dag(
    dag_id="silver_transform",
    description="Transform bronze.trips into silver.trips (typed, deduped, PII joined, quality-gated) and build silver dimensions",
    schedule_interval=None,
    start_date=datetime(2020, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["silver", "spark", "step-5"],
    default_args={
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
    },
)
def silver_transform():
    @task
    def setup_silver_tables():
        _setup_silver_tables()

    @task
    def seed_operators():
        return _seed_operators()

    @task(
        retries=0,
        execution_timeout=timedelta(hours=2),
        pool="bronze_writers",
    )
    def silver_load(source_system: str, city: str, operator: str) -> dict:
        return _silver_load(source_system, city, operator)

    @task(
        retries=0,
        execution_timeout=timedelta(hours=2),
        pool="bronze_writers",
        trigger_rule=TriggerRule.ALL_DONE,
    )
    def build_dimensions() -> dict:
        return _build_dimensions()

    setup = setup_silver_tables()
    seed = seed_operators()
    setup >> seed

    # SCD2 snapshot of silver.stations: runs after build_dimensions updates
    # station coordinates/names, captures any drifts as valid_from/valid_to
    # rows in silver.stations_scd2.
    dbt_snapshot_stations = BashOperator(
        task_id="dbt_snapshot_stations",
        bash_command=f"cd {_DBT_DIR} && dbt snapshot --select stations_scd2 {_DBT_FLAGS}",
        env=_DBT_ENV,
        append_env=True,
        execution_timeout=timedelta(minutes=30),
        pool="bronze_writers",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Triggers gold_aggregate after snapshot settles. ALL_DONE so a single
    # source failure does not block gold.
    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_aggregate",
        trigger_dag_id="gold_aggregate",
        wait_for_completion=False,
        reset_dag_run=False,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    load_tasks = []
    for source_system, meta in SOURCE_METADATA.items():
        t = silver_load.override(task_id=f"silver_load_{source_system}")(
            source_system, meta["city"], meta["operator"],
        )
        seed >> t
        load_tasks.append(t)

    dims = build_dimensions()
    load_tasks >> dims >> dbt_snapshot_stations >> trigger_gold


dag_instance = silver_transform()
