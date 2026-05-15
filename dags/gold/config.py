from __future__ import annotations

# Cities that have data in silver. silver.trips writes one identity
# partition per city, so iterating this list drives the per-partition
# overwrite cadence in gold_aggregate_job.
CITIES: tuple[str, ...] = ("nyc", "jc", "chicago", "dc", "sf")

# Gold table identifiers, in build order. Each city gets one row in
# ops.gold_manifest per table per silver snapshot, so re-running the
# aggregate skips partitions whose silver snapshot has not changed.
GOLD_TABLES: tuple[str, ...] = (
    "demand_patterns",
    "station_utilization",
    "ridership_growth",
    "rider_behavior_segments",
    "electrification_trends",
    "seasonal_demand",
    "operational_efficiency_metrics",
)

GOLD_MANIFEST_TABLE = "lakehouse.ops.gold_manifest"
SILVER_TRIPS_TABLE = "lakehouse.silver.trips"
SILVER_RIDERS_TABLE = "lakehouse.silver.riders"
SILVER_STATIONS_TABLE = "lakehouse.silver.stations"
