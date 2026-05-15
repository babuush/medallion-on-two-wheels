"""
Iceberg maintenance job: compact small files, expire snapshots, remove orphans.

Targets all user-facing lakehouse tables plus ops manifests. Designed to run
weekly via iceberg_maintenance DAG. Each procedure is wrapped in try/except
so a failure on one table does not abort the rest.
"""
from __future__ import annotations

import sys

from pyspark.sql import SparkSession

CATALOG = "lakehouse"

# Tables to compact + expire snapshots on (ops tables included).
_TABLES = [
    f"{CATALOG}.bronze.trips",
    f"{CATALOG}.silver.trips",
    f"{CATALOG}.silver.trips_quarantine",
    f"{CATALOG}.silver.stations",
    f"{CATALOG}.silver.bikes",
    f"{CATALOG}.silver.operators",
    f"{CATALOG}.silver.riders",
    f"{CATALOG}.silver.trip_rider_map",
    f"{CATALOG}.gold.demand_patterns",
    f"{CATALOG}.gold.station_utilization",
    f"{CATALOG}.gold.ridership_growth",
    f"{CATALOG}.gold.rider_behavior_segments",
    f"{CATALOG}.gold.electrification_trends",
    f"{CATALOG}.gold.seasonal_demand",
    f"{CATALOG}.gold.operational_efficiency_metrics",
    f"{CATALOG}.ops.ingestion_manifest",
    f"{CATALOG}.ops.bronze_manifest",
    f"{CATALOG}.ops.silver_manifest",
    f"{CATALOG}.ops.gold_manifest",
    f"{CATALOG}.ops.pii_manifest",
]

# Retain snapshots no older than 7 days (604800000 ms).
_SNAPSHOT_MAX_AGE_MS = 7 * 24 * 3600 * 1000


def _compact(spark: SparkSession, table: str) -> int:
    """Rewrite small files into larger ones. Returns rewritten file count."""
    try:
        result = spark.sql(
            f"CALL {CATALOG}.system.rewrite_data_files(table => '{table}')"
        ).collect()
        return int(result[0]["rewritten_files_count"]) if result else 0
    except Exception as exc:
        print(f"MAINTENANCE_WARN compact failed for {table}: {exc}")
        return 0


def _expire(spark: SparkSession, table: str) -> int:
    """Expire snapshots older than threshold. Returns deleted snapshot count."""
    try:
        result = spark.sql(
            f"""
            CALL {CATALOG}.system.expire_snapshots(
                table => '{table}',
                older_than => TIMESTAMP '{_snapshot_cutoff()}',
                retain_last => 3
            )
            """
        ).collect()
        return int(result[0]["deleted_data_files_count"]) if result else 0
    except Exception as exc:
        print(f"MAINTENANCE_WARN expire failed for {table}: {exc}")
        return 0


def _snapshot_cutoff() -> str:
    from datetime import datetime, timedelta, timezone
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    return cutoff.strftime("%Y-%m-%d %H:%M:%S")


def _remove_orphans(spark: SparkSession, table: str) -> int:
    """Remove files not referenced by any snapshot. Returns deleted file count."""
    try:
        result = spark.sql(
            f"CALL {CATALOG}.system.remove_orphan_files(table => '{table}')"
        ).collect()
        return len(result)
    except Exception as exc:
        print(f"MAINTENANCE_WARN orphan removal failed for {table}: {exc}")
        return 0


def main() -> int:
    spark = SparkSession.builder.appName("iceberg_maintenance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    tables_compacted = 0
    snapshots_expired = 0
    orphans_removed = 0

    for table in _TABLES:
        print(f"MAINTENANCE_INFO processing {table}")
        tables_compacted += 1 if _compact(spark, table) > 0 else 0
        snapshots_expired += _expire(spark, table)
        orphans_removed += _remove_orphans(spark, table)

    print(
        f"MAINTENANCE_RESULT tables_compacted={tables_compacted} "
        f"snapshots_expired={snapshots_expired} "
        f"orphans_removed={orphans_removed} "
        f"app_id={spark.sparkContext.applicationId}"
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
