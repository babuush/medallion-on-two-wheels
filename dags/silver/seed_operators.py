"""
Seed silver.operators from the static OPERATORS list in silver/config.

Pure pyiceberg insert. operator_sk is the 1-based index in the OPERATORS
list so values are stable, predictable, and small. silver_load_job joins
this table by (operator_name, city) and reads operator_sk; it does not
depend on the sk encoding matching any particular hash.

Idempotent: skip if any rows already exist.
"""
from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timezone

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException

from silver.config import OPERATORS
from silver.setup_tables import _get_catalog

log = logging.getLogger(__name__)

_TABLE = "silver.operators"


def seed_operators() -> dict:
    catalog = _get_catalog()
    table = catalog.load_table(_TABLE)

    existing = table.scan().to_pandas().shape[0]
    if existing > 0:
        log.info("silver.operators already seeded (%d rows), skipping.", existing)
        return {"status": "skipped", "rows": existing}

    rows = [
        {"operator_sk": i + 1, **op}
        for i, op in enumerate(OPERATORS)
    ]
    record = pa.table(
        {
            "operator_sk": pa.array([r["operator_sk"] for r in rows], type=pa.int64()),
            "operator_name": pa.array([r["operator_name"] for r in rows], type=pa.string()),
            "city": pa.array([r["city"] for r in rows], type=pa.string()),
            "region": pa.array([r["region"] for r in rows], type=pa.string()),
            "launch_year": pa.array([r["launch_year"] for r in rows], type=pa.int32()),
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
                "silver.operators commit conflict (attempt %d/%d), retrying in %.1fs: %s",
                attempt + 1, max_retries, delay, exc,
            )
            time.sleep(delay)

    log.info("Seeded silver.operators with %d rows.", len(rows))
    return {"status": "success", "rows": len(rows), "ts": datetime.now(timezone.utc).isoformat()}
