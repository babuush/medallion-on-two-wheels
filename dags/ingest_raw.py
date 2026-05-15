"""
DAG 1: ingest_raw
-----------------
Download ZIPs from 5 public bike-share S3 buckets, validate schema contracts,
upload raw CSVs to MinIO, and track idempotency via ops.ingestion_manifest.

Task graph (5 parallel TaskGroups, one per source):
  setup_ops_tables
    → ingest_{source}.list_new_files       (lists files not yet in manifest)
    → ingest_{source}.process_file[*]      (dynamically mapped, one per file)
"""
from __future__ import annotations

import logging
import shutil
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from ingest.config import SOURCES

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Pure Python helpers (called by task callables)
# ---------------------------------------------------------------------------


def _setup_ops_tables() -> None:
    from ingest.setup_tables import ensure_ops_tables

    ensure_ops_tables()


def _list_new_files(source_key: str) -> list[dict]:
    """
    Return one op_kwargs dict per new file (not yet in manifest with status=success).
    Each dict → one dynamically mapped process_file instance.
    """
    from ingest.bucket_lister import list_bucket_files
    from ingest.manifest import get_ingested_filenames

    cfg = SOURCES[source_key]
    available = list_bucket_files(cfg["bucket_url"], cfg["file_pattern"], cfg["start_yyyymm"])
    already_done = get_ingested_filenames(source_key)

    new_files = [f for f in available if f["filename"] not in already_done]
    log.info(
        "[%s] %d available | %d already ingested | %d new",
        source_key,
        len(available),
        len(already_done),
        len(new_files),
    )
    return [{"file_info": f, "source_key": source_key} for f in new_files]


def _process_file(file_info: dict, source_key: str) -> dict:
    """
    Full ingest pipeline for a single source ZIP:
      1. Idempotency guard (re-check manifest on retry)
      2. Download ZIP to temp dir
      3. Extract CSVs (quirk-aware)
      4. Validate schema headers against source contract
      5. Compute MD5 of ZIP
      6. Upload valid CSVs to MinIO raw/
      7. Write manifest entry (success | failed)

    Raises on hard failures so Airflow can retry.
    """
    from ingest.downloader import compute_md5, download_zip, extract_csvs
    from ingest.manifest import get_ingested_filenames, write_manifest_entry
    from ingest.minio_client import upload_csv
    from ingest.schema_normalizer import normalize_legacy_csv
    from ingest.schema_validator import count_rows, is_legacy_schema, validate_schema

    filename: str = file_info["filename"]
    url: str = file_info["url"]
    schema: list[str] = SOURCES[source_key]["schema"]

    # Idempotency guard — handles retries after partial success
    if filename in get_ingested_filenames(source_key):
        log.info("[%s] %s already ingested, skipping.", source_key, filename)
        return {"filename": filename, "status": "skipped"}

    # Deterministic tmp_dir (hash of url) so a partial download from a
    # previous Airflow task retry is reused by download_zip's Range resume.
    url_hash = __import__("hashlib").md5(url.encode()).hexdigest()[:12]
    tmp_dir = Path(tempfile.gettempdir()) / f"ingest_{source_key}_{url_hash}"
    tmp_dir.mkdir(exist_ok=True)
    try:
        zip_path = download_zip(url, tmp_dir)
        zip_checksum = compute_md5(zip_path)
        zip_size = zip_path.stat().st_size

        csv_paths = extract_csvs(zip_path, source_key)
        if not csv_paths:
            write_manifest_entry(
                filename=filename,
                source_system=source_key,
                file_checksum=zip_checksum,
                file_size_bytes=zip_size,
                processing_status="failed",
                retry_count=0,
                row_count=0,
            )
            return {"filename": filename, "status": "failed", "reason": "no_csvs_extracted"}

        valid_csvs: list[Path] = []
        invalid_reasons: list[str] = []
        for csv_path in csv_paths:
            if is_legacy_schema(csv_path):
                normalized_path = csv_path.parent / f"normalized_{csv_path.name}"
                normalize_legacy_csv(csv_path, source_key, normalized_path)
                log.info(
                    "[%s] Legacy schema detected and normalized: %s",
                    source_key, csv_path.name,
                )
                csv_path = normalized_path
            ok, reason = validate_schema(csv_path, schema, source_key)
            if ok:
                valid_csvs.append(csv_path)
            else:
                log.warning("[%s] Schema invalid: %s — %s", source_key, csv_path.name, reason)
                invalid_reasons.append(f"{csv_path.name}: {reason}")

        if not valid_csvs:
            write_manifest_entry(
                filename=filename,
                source_system=source_key,
                file_checksum=zip_checksum,
                file_size_bytes=zip_size,
                processing_status="failed",
                retry_count=0,
                row_count=0,
            )
            return {
                "filename": filename,
                "status": "failed",
                "reason": "schema_mismatch",
                "details": invalid_reasons,
            }

        minio_paths: list[str] = []
        total_rows = 0
        for csv_path in valid_csvs:
            minio_paths.append(upload_csv(csv_path, source_key))
            total_rows += count_rows(csv_path)

        write_manifest_entry(
            filename=filename,
            source_system=source_key,
            file_checksum=zip_checksum,
            file_size_bytes=zip_size,
            processing_status="success",
            retry_count=0,
            row_count=total_rows,
        )
        log.info(
            "[%s] %s done: %d CSV(s), %d rows → %s",
            source_key, filename, len(valid_csvs), total_rows, minio_paths,
        )
        return {
            "filename": filename,
            "status": "success",
            "csv_count": len(valid_csvs),
            "row_count": total_rows,
            "minio_paths": minio_paths,
        }

    except Exception as exc:
        log.exception("[%s] Failed to ingest %s: %s", source_key, filename, exc)
        try:
            write_manifest_entry(
                filename=filename,
                source_system=source_key,
                file_checksum="",
                file_size_bytes=0,
                processing_status="failed",
                retry_count=0,
                row_count=0,
            )
        except Exception:
            log.warning("Could not write failure manifest entry for %s", filename)
        raise  # re-raise so Airflow retries

    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="ingest_raw",
    description="Download bike-share ZIPs → validate schema → upload to MinIO raw/",
    schedule_interval=None,
    start_date=datetime(2020, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ingest", "raw", "step-2"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
    },
)
def ingest_raw():
    @task
    def setup_ops_tables():
        _setup_ops_tables()

    # Defined once, called once per TaskGroup — Airflow 2.3+ supports this;
    # each call gets a scoped task_id (e.g. ingest_citibike_nyc.list_new_files)
    @task(
        retries=3,
        execution_timeout=timedelta(minutes=10),
    )
    def list_new_files(source_key: str) -> list:
        return _list_new_files(source_key)

    @task(
        retries=2,
        execution_timeout=timedelta(hours=3),
        pool="manifest_writers",
    )
    def process_file(file_info: dict, source_key: str) -> dict:
        return _process_file(file_info, source_key)

    setup = setup_ops_tables()

    # Triggers bronze_load once all ingest TaskGroups settle. ALL_DONE so a
    # single source failure does not block bronze loading the rest.
    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze_load",
        trigger_dag_id="bronze_load",
        wait_for_completion=False,
        reset_dag_run=False,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    ingest_groups = []
    for source_key in SOURCES:
        with TaskGroup(group_id=f"ingest_{source_key}") as tg:
            files = list_new_files(source_key)
            process_file.expand_kwargs(files)
        setup >> tg
        ingest_groups.append(tg)

    ingest_groups >> trigger_bronze


dag_instance = ingest_raw()
