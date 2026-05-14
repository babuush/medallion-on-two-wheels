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

_TABLE = "ops.gold_manifest"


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


def get_built_partitions(silver_snapshot_id: int) -> set[tuple[str, str]]:
    """
    Return the set of (gold_table, city) pairs already built against the
    given silver.trips snapshot. The Spark job uses this to skip
    partitions that have not changed since the previous run.
    """
    try:
        catalog = _get_catalog()
        table = catalog.load_table(_TABLE)
        scan = table.scan(
            row_filter=And(
                EqualTo("silver_snapshot_id", silver_snapshot_id),
                EqualTo("status", "success"),
            )
        )
        df = scan.to_pandas()
        if df.empty:
            return set()
        return {(r["gold_table"], r["city"]) for _, r in df.iterrows()}
    except NoSuchTableError:
        return set()
    except Exception as exc:
        log.warning("Could not query gold_manifest (%s); rebuilding all partitions.", exc)
        return set()


def write_gold_manifest_entry(
    gold_table: str,
    city: str,
    silver_snapshot_id: int,
    status: str,
    rows_written: int = 0,
    retry_count: int = 0,
) -> None:
    catalog = _get_catalog()
    table = catalog.load_table(_TABLE)

    manifest_id = (uuid.uuid4().int >> 64) & ((1 << 63) - 1)

    record = pa.table(
        {
            "manifest_id": pa.array([manifest_id], type=pa.int64()),
            "gold_table": pa.array([gold_table], type=pa.string()),
            "city": pa.array([city], type=pa.string()),
            "silver_snapshot_id": pa.array([silver_snapshot_id], type=pa.int64()),
            "ts": pa.array([datetime.now(timezone.utc)], type=pa.timestamp("us", tz="UTC")),
            "status": pa.array([status], type=pa.string()),
            "rows_written": pa.array([rows_written], type=pa.int64()),
            "retry_count": pa.array([retry_count], type=pa.int32()),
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
                "gold_manifest commit conflict (attempt %d/%d), retrying in %.1fs: %s",
                attempt + 1, max_retries, delay, exc,
            )
            time.sleep(delay)

    log.info(
        "gold_manifest entry: %s / %s @snap=%d -> %s (rows=%d)",
        gold_table, city, silver_snapshot_id, status, rows_written,
    )
