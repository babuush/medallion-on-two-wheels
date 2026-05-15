from __future__ import annotations

# Per-source identity (mirrors bronze/pii configs). Iterated by silver_transform DAG.
SOURCE_TO_CITY: dict[str, str] = {
    "citibike_nyc": "nyc",
    "citibike_jc": "jc",
    "divvy": "chicago",
    "capitalbikeshare": "dc",
    "baywheels": "sf",
}

# Static operators dimension. One row per (operator, city) so an
# operator running in multiple cities (citibike NYC + JC) gets distinct
# operator_sk values. operator_sk is hash-derived for determinism.
OPERATORS: list[dict] = [
    {"operator_name": "citibike",          "city": "nyc",     "region": "Northeast",    "launch_year": 2013},
    {"operator_name": "citibike",          "city": "jc",      "region": "Northeast",    "launch_year": 2013},
    {"operator_name": "divvy",             "city": "chicago", "region": "Midwest",      "launch_year": 2013},
    {"operator_name": "capital_bikeshare", "city": "dc",      "region": "Mid-Atlantic", "launch_year": 2010},
    {"operator_name": "baywheels",         "city": "sf",      "region": "West",         "launch_year": 2017},
]

# Quality thresholds applied inline before MERGE into silver.trips.
# Severity actions:
#   critical -> row diverted to silver.trips_quarantine, NOT in silver.trips
#   warning  -> row kept in silver.trips with the rule name appended to
#               quality_warnings ARRAY<STRING>
#   info     -> aggregate-only; logged via summary stats, no row-level action
QUALITY_THRESHOLDS = {
    "max_trip_duration_minutes": 12 * 60,   # 12 hours
    "min_trip_duration_minutes": 0,         # >0 required
    "valid_member_casual": ("member", "casual"),
    "valid_rideable_type": ("classic_bike", "electric_bike", "docked_bike"),
}

SILVER_TRIPS_TABLE = "lakehouse.silver.trips"
SILVER_QUARANTINE_TABLE = "lakehouse.silver.trips_quarantine"
SILVER_STATIONS_TABLE = "lakehouse.silver.stations"
SILVER_BIKES_TABLE = "lakehouse.silver.bikes"
SILVER_OPERATORS_TABLE = "lakehouse.silver.operators"
SILVER_MANIFEST_TABLE = "lakehouse.ops.silver_manifest"

BRONZE_TRIPS_TABLE = "lakehouse.bronze.trips"
TRIP_RIDER_MAP_TABLE = "lakehouse.silver.trip_rider_map"
