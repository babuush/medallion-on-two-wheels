from __future__ import annotations

import csv
import logging
from pathlib import Path

log = logging.getLogger(__name__)


def validate_schema(
    csv_path: Path,
    expected_cols: list[str],
    source_key: str,
) -> tuple[bool, str]:
    """
    Read the CSV header and verify all expected columns are present
    (order-insensitive, case-insensitive, strip whitespace).

    Returns (True, "") on success or (False, reason) on failure.
    """
    try:
        with open(csv_path, newline="", encoding="utf-8-sig") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
    except Exception as exc:
        return False, f"Cannot read CSV header: {exc}"

    if header is None:
        return False, "Empty file (no header row)"

    actual = {col.strip().lower() for col in header}
    expected = {col.strip().lower() for col in expected_cols}
    missing = expected - actual

    if missing:
        log.warning(
            "[%s] %s schema mismatch — missing columns: %s | actual: %s",
            source_key,
            csv_path.name,
            sorted(missing),
            sorted(actual),
        )
        return False, f"Missing columns: {sorted(missing)}"

    return True, ""


def count_rows(csv_path: Path) -> int:
    """Count data rows (excluding header) by scanning newlines."""
    with open(csv_path, "rb") as fh:
        total = sum(1 for _ in fh)
    return max(0, total - 1)


# Columns present in the pre-unified Citi Bike "Trip Duration" format.
# Their presence signals the file needs schema normalization before load.
_LEGACY_INDICATORS = {"tripduration", "trip duration"}


def is_legacy_schema(csv_path: Path) -> bool:
    """True if the CSV uses the pre-unified Citi Bike Trip Duration format."""
    try:
        with open(csv_path, newline="", encoding="utf-8-sig") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
    except Exception:
        return False
    if not header:
        return False
    cols = {c.strip().lower() for c in header}
    return bool(cols & _LEGACY_INDICATORS)
