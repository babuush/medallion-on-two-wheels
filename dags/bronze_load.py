"""
DAG 2: bronze_load
------------------
For each of the 5 sources, list CSVs in MinIO raw/<prefix>/, diff against
ops.bronze_manifest, and submit ONE PySpark job per source covering all
unloaded files. Spark's per-submit cold start (~30 to 60 seconds) makes
per-file submits painfully slow, so batching per source gives a roughly
N-times speedup with no loss of idempotency: the manifest still tracks
every (source_system, source_file) pair, written after Spark commits.

Task graph (5 parallel TaskGroups, one per source):
  setup_bronze_tables
    -> bronze_{source}.list_unloaded_files     (raw listing minus manifest)
    -> bronze_{source}.load_source             (one Spark submit, many files)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from bronze.config import BRONZE_TABLE, RAW_BUCKET, SOURCE_METADATA

log = logging.getLogger(__name__)

_SPARK_JOB_PATH = "/opt/spark_jobs/bronze_load_job.py"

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
    # (SIGABRT exit 134). Bronze does CSV read + Iceberg write so the reader
    # is normally not exercised, but disable for parity with other Spark DAGs.
    "spark.sql.iceberg.vectorization.enabled": "false",
    # Single-executor caps for the 4 GB worker container. Step E lifted the
    # per-source file cap (up to 20 files per Spark submit), so default
    # executor sizing risks OOM on large batches. Matches silver_load.
    "spark.executor.memory": "1500m",
    "spark.executor.cores": "1",
    "spark.cores.max": "1",
    "spark.driver.memory": "1g",
}

def _setup_bronze_tables() -> None:
    from bronze.setup_tables import ensure_bronze_tables

    ensure_bronze_tables()


# Max files per Spark submit. Keeps each job's heap footprint bounded on
# the 4 GB worker; large sources (e.g. NYC with 50+ monthly CSVs) get
# multiple serialized submits via the bronze_writers pool=1 constraint.
_MAX_FILES_PER_BATCH = 20


def _list_unloaded_for_source(source_system: str) -> list[dict]:
    """
    Return one batch dict per chunk of unloaded files for the source.
    Empty list when nothing to load; multiple dicts when files exceed
    _MAX_FILES_PER_BATCH. bronze_writers pool=1 serializes the submits.
    """
    from bronze.manifest import get_loaded_source_files
    from bronze.raw_lister import list_raw_csvs

    meta = SOURCE_METADATA[source_system]
    available = list_raw_csvs(RAW_BUCKET, meta["raw_prefix"])
    already_loaded = get_loaded_source_files(source_system)

    new = [f for f in available if f["source_file"] not in already_loaded]
    log.info(
        "[%s] %d available | %d loaded | %d to load (%d batches of <= %d)",
        source_system, len(available), len(already_loaded), len(new),
        -(-len(new) // _MAX_FILES_PER_BATCH) if new else 0,
        _MAX_FILES_PER_BATCH,
    )
    if not new:
        return []

    chunks = [new[i:i + _MAX_FILES_PER_BATCH] for i in range(0, len(new), _MAX_FILES_PER_BATCH)]
    return [
        {
            "source_system": source_system,
            "source_files": [f["source_file"] for f in chunk],
            "minio_paths": [f["minio_path"] for f in chunk],
            "city": meta["city"],
            "operator": meta["operator"],
        }
        for chunk in chunks
    ]


def _load_source(batch: dict) -> dict:
    """
    Submit one Spark job that loads every unloaded CSV for a source, then
    write per-file manifest entries on success. One Spark cold start covers
    N files instead of N cold starts for N files, the dominant POC speedup.

    Row counts and spark_app_id are captured by tee-ing the spark-submit
    stdout via CapturingSparkSubmitHook and parsing the
    ``BRONZE_LOAD_RESULT source_file=X rows=N app_id=Y`` lines the
    Spark job emits per source_file.
    """
    from bronze.manifest import write_bronze_manifest_entry
    from common.spark_hook import CapturingSparkSubmitHook, parse_markers

    application_args = [
        "--source-system", batch["source_system"],
        "--source-files", ",".join(batch["source_files"]),
        "--minio-paths", ",".join(batch["minio_paths"]),
        "--city", batch["city"],
        "--operator", batch["operator"],
    ]

    hook = CapturingSparkSubmitHook(
        conn_id="spark_default",
        name=f"bronze_load_{batch['source_system']}_{len(batch['source_files'])}files",
        application_args=application_args,
        jars=_SPARK_JARS,
        conf=_SPARK_CONF,
        verbose=False,
        capture_prefixes=("BRONZE_LOAD_RESULT",),
    )

    hook.submit(application=_SPARK_JOB_PATH)

    markers = parse_markers(hook.captured, "BRONZE_LOAD_RESULT")
    rows_by_file = {m["source_file"]: int(m.get("rows", "0")) for m in markers}
    app_ids = {m.get("app_id", "") for m in markers}
    spark_app_id = next(iter(app_ids), "") if app_ids else ""

    for source_file, minio_path in zip(batch["source_files"], batch["minio_paths"]):
        write_bronze_manifest_entry(
            source_system=batch["source_system"],
            source_file=source_file,
            minio_path=minio_path,
            processing_status="success",
            retry_count=0,
            row_count=rows_by_file.get(source_file, 0),
            spark_app_id=spark_app_id,
        )

    log.info(
        "[%s] %d files loaded -> %s",
        batch["source_system"], len(batch["source_files"]), BRONZE_TABLE,
    )
    return {
        "source_system": batch["source_system"],
        "files_loaded": len(batch["source_files"]),
    }


@dag(
    dag_id="bronze_load",
    description="Load raw CSVs from MinIO into Iceberg lakehouse.bronze.trips via PySpark (batched per source)",
    schedule_interval=None,
    start_date=datetime(2020, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["bronze", "spark", "step-3"],
    default_args={
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
    },
)
def bronze_load():
    @task
    def setup_bronze_tables():
        _setup_bronze_tables()

    @task(
        retries=0,
        execution_timeout=timedelta(minutes=10),
    )
    def list_unloaded_for_source(source_system: str) -> list:
        return _list_unloaded_for_source(source_system)

    @task(
        retries=0,
        execution_timeout=timedelta(hours=3),
        pool="bronze_writers",
    )
    def load_source(batch: dict) -> dict:
        return _load_source(batch)

    setup = setup_bronze_tables()

    # Triggers pii_fabrication once all bronze TaskGroups settle. ALL_DONE so
    # a single source failure does not block PII fabrication for the rest.
    trigger_pii = TriggerDagRunOperator(
        task_id="trigger_pii_fabrication",
        trigger_dag_id="pii_fabrication",
        wait_for_completion=False,
        reset_dag_run=False,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    bronze_groups = []
    for source_system in SOURCE_METADATA:
        with TaskGroup(group_id=f"bronze_{source_system}") as tg:
            batches = list_unloaded_for_source(source_system)
            load_source.expand(batch=batches)
        setup >> tg
        bronze_groups.append(tg)

    bronze_groups >> trigger_pii


dag_instance = bronze_load()
