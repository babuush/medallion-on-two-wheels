"""
DAG 2: bronze_load
------------------
For each of the 5 sources, list CSVs in MinIO raw/<prefix>/, diff against
ops.bronze_manifest, and submit one PySpark job per unloaded file to the
spark-master cluster. On Spark success, write a bronze manifest entry so
re-runs are idempotent.

Task graph (5 parallel TaskGroups, one per source):
  setup_bronze_tables
    -> bronze_{source}.list_unloaded_files     (raw listing minus manifest)
    -> bronze_{source}.load_file[*]            (dynamically mapped per file)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup

from bronze.config import BRONZE_TABLE, RAW_BUCKET, SOURCE_METADATA

log = logging.getLogger(__name__)

_SPARK_JOB_PATH = "/opt/spark_jobs/bronze_load_job.py"


def _setup_bronze_tables() -> None:
    from bronze.setup_tables import ensure_bronze_tables

    ensure_bronze_tables()


def _list_unloaded_files(source_system: str) -> list[dict]:
    from bronze.manifest import get_loaded_source_files
    from bronze.raw_lister import list_raw_csvs

    meta = SOURCE_METADATA[source_system]
    available = list_raw_csvs(RAW_BUCKET, meta["raw_prefix"])
    already_loaded = get_loaded_source_files(source_system)

    new = [f for f in available if f["source_file"] not in already_loaded]
    log.info(
        "[%s] %d available | %d loaded | %d to load",
        source_system, len(available), len(already_loaded), len(new),
    )
    return [
        {
            "source_system": source_system,
            "source_file": f["source_file"],
            "minio_path": f["minio_path"],
            "city": meta["city"],
            "operator": meta["operator"],
        }
        for f in new
    ]


def _load_one_file(load_args: dict) -> dict:
    """
    Submit one Spark job for one CSV via SparkSubmitHook, then write a
    bronze manifest entry. Hook (not Operator) lets us bind the manifest
    write to the same Airflow task instance as the spark-submit, which is
    cleaner under dynamic task mapping than chaining two operators.
    """
    from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook

    from bronze.manifest import write_bronze_manifest_entry

    application_args = [
        "--source-system", load_args["source_system"],
        "--source-file", load_args["source_file"],
        "--minio-path", load_args["minio_path"],
        "--city", load_args["city"],
        "--operator", load_args["operator"],
    ]

    hook = SparkSubmitHook(
        conn_id="spark_default",
        name=f"bronze_load_{load_args['source_system']}_{load_args['source_file']}",
        application_args=application_args,
        verbose=False,
    )

    try:
        hook.submit(application=_SPARK_JOB_PATH)
    except Exception:
        log.exception("Spark submission failed for %s", load_args["source_file"])
        write_bronze_manifest_entry(
            source_system=load_args["source_system"],
            source_file=load_args["source_file"],
            minio_path=load_args["minio_path"],
            processing_status="failed",
            retry_count=0,
            row_count=0,
            spark_app_id="",
        )
        raise

    # row_count tracked in Spark job stdout (BRONZE_LOAD_RESULT marker).
    # Manifest entry stays simple: success means the append committed to
    # Iceberg. Future: parse stdout via hook log capture for exact count.
    write_bronze_manifest_entry(
        source_system=load_args["source_system"],
        source_file=load_args["source_file"],
        minio_path=load_args["minio_path"],
        processing_status="success",
        retry_count=0,
        row_count=0,
        spark_app_id="",
    )
    log.info(
        "[%s] %s -> %s",
        load_args["source_system"], load_args["source_file"], BRONZE_TABLE,
    )
    return {"source_file": load_args["source_file"], "status": "success"}


@dag(
    dag_id="bronze_load",
    description="Load raw CSVs from MinIO into Iceberg lakehouse.bronze.trips via PySpark",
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
    def list_unloaded_files(source_system: str) -> list:
        return _list_unloaded_files(source_system)

    @task(
        retries=0,
        execution_timeout=timedelta(hours=2),
        pool="manifest_writers",
    )
    def load_file(load_args: dict) -> dict:
        return _load_one_file(load_args)

    setup = setup_bronze_tables()

    for source_system in SOURCE_METADATA:
        with TaskGroup(group_id=f"bronze_{source_system}") as tg:
            files = list_unloaded_files(source_system)
            load_file.expand(load_args=files)
        setup >> tg


dag_instance = bronze_load()
