from __future__ import annotations

UNIFIED_SCHEMA: list[str] = [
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

SOURCES: dict[str, dict] = {
    "citibike_nyc": {
        # Shared bucket with JC; NYC files start with digits (no JC- prefix)
        "bucket_url": "https://s3.amazonaws.com/tripdata/",
        # Matches both yearly (2020-) and monthly (202001-) formats; excludes JC-
        "file_pattern": r"^\d{4,6}-citibike-tripdata",
        # yearly_zip_nested quirk handles 2020-2023 yearly ZIPs; start from 202001
        "start_yyyymm": 202001,
        "schema": UNIFIED_SCHEMA,
        "raw_prefix": "citibike_nyc",
        # yearly_zip_nested: 2020-2023 are yearly ZIPs containing monthly CSVs
        # part_files_2024: 2024+ monthly ZIPs contain partN.csv files
        "quirks": ["yearly_zip_nested", "part_files_2024"],
    },
    "citibike_jc": {
        "bucket_url": "https://s3.amazonaws.com/tripdata/",
        "file_pattern": r"^JC-\d{6}",
        # JC switched to the unified ride_id schema around 2024-04.
        # Files before that use the pre-unified Trip Duration format, which
        # schema_normalizer.py remaps to the unified schema at ingest time.
        "start_yyyymm": 202401,
        "schema": UNIFIED_SCHEMA,
        "raw_prefix": "citibike_jc",
        # jc_typo_202207: JC-202207-citbike-tripdata.csv.zip (missing 'i')
        "quirks": ["jc_typo_202207", "mixed_extensions"],
    },
    "divvy": {
        "bucket_url": "https://divvy-tripdata.s3.amazonaws.com/",
        "file_pattern": r"^\d{6}-divvy-tripdata",
        # New unified schema starts at 202004; pre-202004 has different columns
        "start_yyyymm": 202004,
        "schema": UNIFIED_SCHEMA,
        "raw_prefix": "divvy",
        "quirks": [],
    },
    "capitalbikeshare": {
        "bucket_url": "https://s3.amazonaws.com/capitalbikeshare-data/",
        "file_pattern": r"^\d{6}-capitalbikeshare-tripdata",
        "start_yyyymm": 202001,
        "schema": UNIFIED_SCHEMA,
        "raw_prefix": "capitalbikeshare",
        "quirks": [],
    },
    "baywheels": {
        "bucket_url": "https://s3.amazonaws.com/baywheels-data/",
        "file_pattern": r"^\d{6}-baywheels-tripdata",
        "start_yyyymm": 202001,
        "schema": UNIFIED_SCHEMA,
        "raw_prefix": "baywheels",
        # baywheels_typo_202211: 202211-baywheeels-tripdata.csv.zip (3 e's)
        "quirks": ["baywheels_typo_202211", "mixed_extensions"],
    },
}
