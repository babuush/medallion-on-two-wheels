from __future__ import annotations

import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.expressions import EqualTo

log = logging.getLogger(__name__)

_TABLE = "ops.ingestion_manifest"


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


def get_ingested_filenames(source_key: str) -> set[str]:
    """
    Return filenames already attempted for a given source (any status).

    Excluding only success entries caused failed schema-mismatch files to
    re-appear as new on every run (they would never pass validation, so
    re-ingesting them is always a no-op that writes another failed entry).
    Blocking on any-status prevents that infinite retry loop.
    """
    try:
        catalog = _get_catalog()
        table = catalog.load_table(_TABLE)
        scan = table.scan(row_filter=EqualTo("source_system", source_key))
        df = scan.to_pandas()
        return set(df["filename"].tolist())
    except NoSuchTableError:
        log.info("Manifest table not yet created; treating all files as new.")
        return set()
    except Exception as exc:
        log.warning("Could not query manifest (%s); treating all files as new.", exc)
        return set()


def write_manifest_entry(
    filename: str,
    source_system: str,
    file_checksum: str,
    file_size_bytes: int,
    processing_status: str,
    retry_count: int,
    row_count: int,
) -> None:
    """Append one row to ops.ingestion_manifest."""
    catalog = _get_catalog()
    table = catalog.load_table(_TABLE)

    # Shift right 64 bits (upper 64 of 128) then mask to 63 bits to stay within signed int64
    manifest_id = (uuid.uuid4().int >> 64) & ((1 << 63) - 1)

    record = pa.table(
        {
            "manifest_id": pa.array([manifest_id], type=pa.int64()),
            "filename": pa.array([filename], type=pa.string()),
            "source_system": pa.array([source_system], type=pa.string()),
            "file_checksum": pa.array([file_checksum], type=pa.string()),
            "file_size_bytes": pa.array([file_size_bytes], type=pa.int64()),
            "ingestion_timestamp": pa.array(
                [datetime.now(timezone.utc)], type=pa.timestamp("us", tz="UTC")
            ),
            "processing_status": pa.array([processing_status], type=pa.string()),
            "retry_count": pa.array([retry_count], type=pa.int32()),
            "row_count": pa.array([row_count], type=pa.int64()),
        }
    )
    # Retry on Iceberg optimistic concurrency conflicts (multiple parallel tasks
    # writing to the same table simultaneously causes 409 on branch creation).
    # Capped exponential backoff: many short attempts beat few long ones under contention.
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
                "Iceberg commit conflict (attempt %d/%d), retrying in %.1fs: %s",
                attempt + 1, max_retries, delay, exc,
            )
            time.sleep(delay)

    log.info(
        "Manifest entry written: %s / %s → %s", source_system, filename, processing_status
    )
