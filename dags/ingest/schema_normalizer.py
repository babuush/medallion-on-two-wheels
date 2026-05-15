"""
Normalize pre-unified Citi Bike CSVs (Trip Duration format, pre-2021 NYC /
pre-2024-04 JC) to the unified ride_id schema before upload to MinIO.

Called from ingest_raw._process_file when is_legacy_schema() returns True.
"""
from __future__ import annotations

import csv
from pathlib import Path

# Old column name (lowercase, stripped) -> unified column name.
# None = drop the column (no equivalent in unified schema).
_OLD_TO_NEW: dict[str, str | None] = {
    "tripduration": None,
    "trip duration": None,
    "starttime": "started_at",
    "start time": "started_at",
    "stoptime": "ended_at",
    "stop time": "ended_at",
    "start station id": "start_station_id",
    "start station name": "start_station_name",
    "start station latitude": "start_lat",
    "start station longitude": "start_lng",
    "end station id": "end_station_id",
    "end station name": "end_station_name",
    "end station latitude": "end_lat",
    "end station longitude": "end_lng",
    "usertype": "member_casual",
    "user type": "member_casual",
    "birth year": None,
    "gender": None,
}

_UNIFIED_COLS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
]


def normalize_legacy_csv(src_path: Path, source_key: str, dest_path: Path) -> None:
    """
    Read a pre-unified Citi Bike CSV and write a unified-schema CSV to dest_path.

    ride_id is synthesized as legacy_{source_key}_{bikeid}_{starttime} so
    it is deterministic and unique within the dataset without needing UUIDs.
    rideable_type defaults to "classic_bike" (old format has no equivalent).
    member_casual values (Subscriber/Customer) are kept as-is; the silver
    quality gate normalises them to member/casual via its enum check.
    """
    with (
        open(src_path, newline="", encoding="utf-8-sig") as fin,
        open(dest_path, "w", newline="", encoding="utf-8") as fout,
    ):
        reader = csv.DictReader(fin)
        raw_fields = [f.strip() for f in (reader.fieldnames or [])]

        bikeid_col = next(
            (f for f in raw_fields if f.lower() in ("bikeid", "bike id")), None
        )
        starttime_col = next(
            (f for f in raw_fields if f.lower() in ("starttime", "start time")), None
        )

        col_map = {
            f: _OLD_TO_NEW[f.lower()]
            for f in raw_fields
            if f.lower() in _OLD_TO_NEW and _OLD_TO_NEW[f.lower()] is not None
        }

        writer = csv.DictWriter(fout, fieldnames=_UNIFIED_COLS, extrasaction="ignore")
        writer.writeheader()

        for row in reader:
            out: dict[str, str] = {}
            for old_col, new_col in col_map.items():
                out[new_col] = row.get(old_col, "") or ""

            bikeid = (row.get(bikeid_col, "") or "") if bikeid_col else ""
            starttime = (row.get(starttime_col, "") or "") if starttime_col else ""
            out["ride_id"] = f"legacy_{source_key}_{bikeid}_{starttime}"
            out.setdefault("rideable_type", "classic_bike")
            for col in _UNIFIED_COLS:
                out.setdefault(col, "")

            writer.writerow(out)
