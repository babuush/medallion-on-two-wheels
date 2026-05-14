from __future__ import annotations

import logging
import os

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

log = logging.getLogger(__name__)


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


# Every gold table partitions identity on city so the Spark job can
# INSERT OVERWRITE a single city slice without touching the rest.

_DEMAND_PATTERNS = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "day_of_week", IntegerType(), required=False),   # 1=Sun ... 7=Sat
    NestedField(3, "hour_of_day", IntegerType(), required=False),   # 0..23
    NestedField(4, "trip_count", LongType(), required=False),
    NestedField(5, "avg_duration_minutes", DoubleType(), required=False),
    NestedField(6, "member_share", DoubleType(), required=False),
)
_DEMAND_PATTERNS_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

_STATION_UTILIZATION = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "station_sk", LongType(), required=False),
    NestedField(3, "station_name", StringType(), required=False),
    NestedField(4, "starts_count", LongType(), required=False),
    NestedField(5, "ends_count", LongType(), required=False),
    NestedField(6, "total_count", LongType(), required=False),
    NestedField(7, "imbalance_ratio", DoubleType(), required=False),
    NestedField(8, "utilization_rank", IntegerType(), required=False),
    NestedField(9, "utilization_decile", IntegerType(), required=False),
)
_STATION_UTILIZATION_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

_RIDERSHIP_GROWTH = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "year_month", StringType(), required=False),     # YYYY-MM
    NestedField(3, "trip_count", LongType(), required=False),
    NestedField(4, "mom_pct_change", DoubleType(), required=False),
    NestedField(5, "yoy_pct_change", DoubleType(), required=False),
)
_RIDERSHIP_GROWTH_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

_RIDER_BEHAVIOR_SEGMENTS = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "rider_type", StringType(), required=False),
    NestedField(3, "rider_count", LongType(), required=False),
    NestedField(4, "trip_count", LongType(), required=False),
    NestedField(5, "avg_trip_duration_minutes", DoubleType(), required=False),
    NestedField(6, "avg_trips_per_rider", DoubleType(), required=False),
    NestedField(7, "weekday_trip_pct", DoubleType(), required=False),
    NestedField(8, "weekend_trip_pct", DoubleType(), required=False),
    NestedField(9, "am_peak_trip_pct", DoubleType(), required=False),   # 6 to 10
    NestedField(10, "pm_peak_trip_pct", DoubleType(), required=False),  # 16 to 20
)
_RIDER_BEHAVIOR_SEGMENTS_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

_ELECTRIFICATION_TRENDS = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "year_month", StringType(), required=False),
    NestedField(3, "rideable_type", StringType(), required=False),
    NestedField(4, "trip_count", LongType(), required=False),
    NestedField(5, "share_pct", DoubleType(), required=False),
)
_ELECTRIFICATION_TRENDS_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

_SEASONAL_DEMAND = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "year", IntegerType(), required=False),
    NestedField(3, "quarter", IntegerType(), required=False),
    NestedField(4, "trip_count", LongType(), required=False),
    NestedField(5, "avg_duration_minutes", DoubleType(), required=False),
    NestedField(6, "member_share", DoubleType(), required=False),
)
_SEASONAL_DEMAND_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

_OPERATIONAL_EFFICIENCY_METRICS = Schema(
    NestedField(1, "city", StringType(), required=False),
    NestedField(2, "total_trips", LongType(), required=False),
    NestedField(3, "avg_duration_minutes", DoubleType(), required=False),
    NestedField(4, "trips_per_station", DoubleType(), required=False),
    NestedField(5, "member_ratio", DoubleType(), required=False),
    NestedField(6, "electric_share", DoubleType(), required=False),
    NestedField(7, "station_count", LongType(), required=False),
    NestedField(8, "rider_count", LongType(), required=False),
)
_OPERATIONAL_EFFICIENCY_METRICS_PART = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="city"),
)

# ops.gold_manifest tracks one row per (gold_table, city, silver_snapshot_id)
# so a subsequent run can skip partitions where silver has not changed.
_GOLD_MANIFEST = Schema(
    NestedField(1, "manifest_id", LongType(), required=False),
    NestedField(2, "gold_table", StringType(), required=False),
    NestedField(3, "city", StringType(), required=False),
    NestedField(4, "silver_snapshot_id", LongType(), required=False),
    NestedField(5, "ts", TimestamptzType(), required=False),
    NestedField(6, "status", StringType(), required=False),
    NestedField(7, "rows_written", LongType(), required=False),
    NestedField(8, "retry_count", IntegerType(), required=False),
)


_TABLES: tuple[tuple[str, Schema, PartitionSpec | None], ...] = (
    ("gold.demand_patterns", _DEMAND_PATTERNS, _DEMAND_PATTERNS_PART),
    ("gold.station_utilization", _STATION_UTILIZATION, _STATION_UTILIZATION_PART),
    ("gold.ridership_growth", _RIDERSHIP_GROWTH, _RIDERSHIP_GROWTH_PART),
    ("gold.rider_behavior_segments", _RIDER_BEHAVIOR_SEGMENTS, _RIDER_BEHAVIOR_SEGMENTS_PART),
    ("gold.electrification_trends", _ELECTRIFICATION_TRENDS, _ELECTRIFICATION_TRENDS_PART),
    ("gold.seasonal_demand", _SEASONAL_DEMAND, _SEASONAL_DEMAND_PART),
    ("gold.operational_efficiency_metrics", _OPERATIONAL_EFFICIENCY_METRICS, _OPERATIONAL_EFFICIENCY_METRICS_PART),
    ("ops.gold_manifest", _GOLD_MANIFEST, None),
)


def ensure_gold_tables() -> None:
    """Create gold namespace + all gold.* tables + ops.gold_manifest if missing."""
    catalog = _get_catalog()

    for ns in ("gold", "ops"):
        try:
            catalog.create_namespace(ns)
            log.info("Created namespace: %s", ns)
        except NamespaceAlreadyExistsError:
            pass

    for ident, schema, partition in _TABLES:
        try:
            kwargs = {"identifier": ident, "schema": schema}
            if partition is not None:
                kwargs["partition_spec"] = partition
            catalog.create_table(**kwargs)
            log.info("Created table: %s", ident)
        except TableAlreadyExistsError:
            log.debug("Table already exists: %s", ident)
