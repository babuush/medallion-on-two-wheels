from __future__ import annotations

import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.expressions import And, EqualTo

log = logging.getLogger(__name__)

_TABLE = "ops.bronze_manifest"


def _get_catalog() -> RestCatalog:
    return RestCatalog(
        "default",
        **{
            "uri": os.environ.get("ICEBERG_REST_URL", "http://iceberg-rest:8181"),
            "s3.endpoint": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", ""),
            "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
            "s3.path-style-access": "true",
        },
    )


def get_loaded_source_files(source_system: str) -> set[str]:
    """Return the set of source_file values already successfully loaded into Bronze."""
    try:
        catalog = _get_catalog()
        table = catalog.load_table(_TABLE)
        scan = table.scan(
            row_filter=And(
                EqualTo("source_system", source_system),
                EqualTo("processing_status", "success"),
            )
        )
        df = scan.to_pandas()
        return set(df["source_file"].tolist())
    except NoSuchTableError:
        log.info("Bronze manifest not yet created; treating all files as new.")
        return set()
    except Exception as exc:
        log.warning("Could not query bronze manifest (%s); treating all files as new.", exc)
        return set()


def write_bronze_manifest_entry(
    source_system: str,
    source_file: str,
    minio_path: str,
    processing_status: str,
    retry_count: int,
    row_count: int,
    spark_app_id: str,
) -> None:
    """Append one row to ops.bronze_manifest with capped exponential backoff."""
    catalog = _get_catalog()
    table = catalog.load_table(_TABLE)

    manifest_id = (uuid.uuid4().int >> 64) & ((1 << 63) - 1)

    record = pa.table(
        {
            "manifest_id": pa.array([manifest_id], type=pa.int64()),
            "source_system": pa.array([source_system], type=pa.string()),
            "source_file": pa.array([source_file], type=pa.string()),
            "minio_path": pa.array([minio_path], type=pa.string()),
            "load_timestamp": pa.array(
                [datetime.now(timezone.utc)], type=pa.timestamp("us", tz="UTC")
            ),
            "processing_status": pa.array([processing_status], type=pa.string()),
            "retry_count": pa.array([retry_count], type=pa.int32()),
            "row_count": pa.array([row_count], type=pa.int64()),
            "spark_app_id": pa.array([spark_app_id], type=pa.string()),
        }
    )

    max_retries = 30
    max_delay = 10.0
    for attempt in range(max_retries):
        try:
            table.append(record)
            break
        except CommitFailedException as exc:
            if attempt == max_retries - 1:
                raise
            delay = min(max_delay, random.uniform(0.5, 1.5) * (2 ** min(attempt, 4)))
            log.warning(
                "Bronze manifest commit conflict (attempt %d/%d), retrying in %.1fs: %s",
                attempt + 1, max_retries, delay, exc,
            )
            time.sleep(delay)

    log.info(
        "Bronze manifest entry written: %s / %s -> %s",
        source_system, source_file, processing_status,
    )
