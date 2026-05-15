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
from pyiceberg.expressions import And, EqualTo, GreaterThan

log = logging.getLogger(__name__)

_TABLE = "ops.silver_manifest"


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


def is_target_done(source_system: str, target_table: str) -> bool:
    """True if a success entry exists for (source_system, target_table)."""
    try:
        catalog = _get_catalog()
        table = catalog.load_table(_TABLE)
        scan = table.scan(
            row_filter=And(
                And(
                    EqualTo("source_system", source_system),
                    EqualTo("target_table", target_table),
                ),
                EqualTo("status", "success"),
            )
        )
        return scan.to_pandas().shape[0] > 0
    except NoSuchTableError:
        return False
    except Exception as exc:
        log.warning("Could not query silver_manifest (%s); treating as not done.", exc)
        return False


def get_last_ingestion_timestamp(source_system: str) -> datetime | None:
    """
    Return the max_ingestion_timestamp from the most recent successful
    silver.trips run for this source, or None if no successful run exists.
    The returned timestamp is used as the incremental watermark: the next
    silver run reads only bronze rows with ingestion_timestamp > this value.
    """
    try:
        catalog = _get_catalog()
        table = catalog.load_table(_TABLE)
        scan = table.scan(
            row_filter=And(
                EqualTo("source_system", source_system),
                EqualTo("target_table", "trips"),
                EqualTo("status", "success"),
            )
        )
        df = scan.to_pandas()
        if df.empty or "max_ingestion_timestamp" not in df.columns:
            return None
        df = df.dropna(subset=["max_ingestion_timestamp"])
        if df.empty:
            return None
        latest = df.sort_values("ts").iloc[-1]["max_ingestion_timestamp"]
        ts = latest
        if hasattr(ts, "to_pydatetime"):
            ts = ts.to_pydatetime()
        if ts.tzinfo is None:
            import pytz
            ts = ts.replace(tzinfo=pytz.UTC)
        return ts
    except NoSuchTableError:
        return None
    except Exception as exc:
        log.warning("Could not read last ingestion timestamp (%s); will do full scan.", exc)
        return None


def has_new_bronze_data(source_system: str, since_ts: datetime) -> bool:
    """
    True if ops.bronze_manifest has any success entry with load_timestamp
    after since_ts for this source. Used to skip the Spark cold start when
    no new bronze files have been loaded since the last silver run.
    """
    try:
        catalog = _get_catalog()
        table = catalog.load_table("ops.bronze_manifest")
        scan = table.scan(
            row_filter=And(
                EqualTo("source_system", source_system),
                EqualTo("processing_status", "success"),
                GreaterThan("load_timestamp", since_ts),
            )
        )
        return scan.to_pandas().shape[0] > 0
    except NoSuchTableError:
        return True  # no manifest = assume new data
    except Exception as exc:
        log.warning("Could not check bronze manifest for new data (%s); assuming new.", exc)
        return True


def write_silver_manifest_entry(
    source_system: str,
    target_table: str,
    status: str,
    rows_processed: int = 0,
    rows_quarantined: int = 0,
    retry_count: int = 0,
    max_ingestion_timestamp: datetime | None = None,
) -> None:
    catalog = _get_catalog()
    table = catalog.load_table(_TABLE)

    manifest_id = (uuid.uuid4().int >> 64) & ((1 << 63) - 1)

    max_ts_arr = pa.array(
        [max_ingestion_timestamp] if max_ingestion_timestamp else [None],
        type=pa.timestamp("us", tz="UTC"),
    )

    record = pa.table(
        {
            "manifest_id": pa.array([manifest_id], type=pa.int64()),
            "source_system": pa.array([source_system], type=pa.string()),
            "target_table": pa.array([target_table], type=pa.string()),
            "ts": pa.array([datetime.now(timezone.utc)], type=pa.timestamp("us", tz="UTC")),
            "status": pa.array([status], type=pa.string()),
            "rows_processed": pa.array([rows_processed], type=pa.int64()),
            "rows_quarantined": pa.array([rows_quarantined], type=pa.int64()),
            "retry_count": pa.array([retry_count], type=pa.int32()),
            "max_ingestion_timestamp": max_ts_arr,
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
                "silver_manifest commit conflict (attempt %d/%d), retrying in %.1fs: %s",
                attempt + 1, max_retries, delay, exc,
            )
            time.sleep(delay)

    log.info(
        "silver_manifest entry: %s / %s -> %s (proc=%d quar=%d)",
        source_system, target_table, status, rows_processed, rows_quarantined,
    )
