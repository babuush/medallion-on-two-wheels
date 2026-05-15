from __future__ import annotations

import logging
import os

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    ListType,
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


# silver.trips: canonical typed schema. PII (rider_sk) and dimension FKs joined
# in. Append-only at the DAG level via MERGE INTO by ride_id.
_TRIPS_SCHEMA = Schema(
    NestedField(1, "ride_id", StringType(), required=False),
    NestedField(2, "rideable_type", StringType(), required=False),
    NestedField(3, "started_at", TimestamptzType(), required=False),
    NestedField(4, "ended_at", TimestamptzType(), required=False),
    NestedField(5, "trip_duration_minutes", DoubleType(), required=False),
    NestedField(6, "start_station_name", StringType(), required=False),
    NestedField(7, "start_station_id", StringType(), required=False),
    NestedField(8, "end_station_name", StringType(), required=False),
    NestedField(9, "end_station_id", StringType(), required=False),
    NestedField(10, "start_lat", DoubleType(), required=False),
    NestedField(11, "start_lng", DoubleType(), required=False),
    NestedField(12, "end_lat", DoubleType(), required=False),
    NestedField(13, "end_lng", DoubleType(), required=False),
    NestedField(14, "member_casual", StringType(), required=False),
    NestedField(15, "city", StringType(), required=False),
    NestedField(16, "operator", StringType(), required=False),
    NestedField(17, "rider_sk", LongType(), required=False),
    NestedField(18, "station_start_sk", LongType(), required=False),
    NestedField(19, "station_end_sk", LongType(), required=False),
    NestedField(20, "bike_sk", LongType(), required=False),
    NestedField(21, "operator_sk", LongType(), required=False),
    NestedField(22, "source_file", StringType(), required=False),
    NestedField(23, "ingestion_timestamp", TimestamptzType(), required=False),
    NestedField(24, "silver_processed_at", TimestamptzType(), required=False),
    NestedField(
        25,
        "quality_warnings",
        ListType(element_id=26, element_type=StringType(), element_required=False),
        required=False,
    ),
)

# PARTITIONED BY (city, months(started_at))
_TRIPS_PARTITION = PartitionSpec(
    PartitionField(source_id=15, field_id=1000, transform=IdentityTransform(), name="city"),
    PartitionField(source_id=3, field_id=1001, transform=MonthTransform(), name="started_at_month"),
)

# silver.trips_quarantine: critical failures. Same shape as trips but no
# guarantees on rider_sk / dimension FKs (we still try to attach them) and
# carries failure_reasons. Partitioned by ingestion_timestamp because
# started_at may itself be the failing field.
_QUARANTINE_SCHEMA = Schema(
    NestedField(1, "ride_id", StringType(), required=False),
    NestedField(2, "rideable_type", StringType(), required=False),
    NestedField(3, "started_at", TimestamptzType(), required=False),
    NestedField(4, "ended_at", TimestamptzType(), required=False),
    NestedField(5, "trip_duration_minutes", DoubleType(), required=False),
    NestedField(6, "start_station_name", StringType(), required=False),
    NestedField(7, "start_station_id", StringType(), required=False),
    NestedField(8, "end_station_name", StringType(), required=False),
    NestedField(9, "end_station_id", StringType(), required=False),
    NestedField(10, "start_lat", DoubleType(), required=False),
    NestedField(11, "start_lng", DoubleType(), required=False),
    NestedField(12, "end_lat", DoubleType(), required=False),
    NestedField(13, "end_lng", DoubleType(), required=False),
    NestedField(14, "member_casual", StringType(), required=False),
    NestedField(15, "city", StringType(), required=False),
    NestedField(16, "operator", StringType(), required=False),
    NestedField(17, "source_file", StringType(), required=False),
    NestedField(18, "ingestion_timestamp", TimestamptzType(), required=False),
    NestedField(19, "silver_processed_at", TimestamptzType(), required=False),
    NestedField(
        20,
        "failure_reasons",
        ListType(element_id=21, element_type=StringType(), element_required=False),
        required=False,
    ),
)

_QUARANTINE_PARTITION = PartitionSpec(
    PartitionField(source_id=15, field_id=1000, transform=IdentityTransform(), name="city"),
    PartitionField(source_id=18, field_id=1001, transform=MonthTransform(), name="ingestion_month"),
)

# silver.stations: one row per (city, source_station_id). station_sk is a
# deterministic hash of those two so re-MERGEs hit the same row.
_STATIONS_SCHEMA = Schema(
    NestedField(1, "station_sk", LongType(), required=False),
    NestedField(2, "source_station_id", StringType(), required=False),
    NestedField(3, "station_name", StringType(), required=False),
    NestedField(4, "city", StringType(), required=False),
    NestedField(5, "operator_sk", LongType(), required=False),
    NestedField(6, "lat", DoubleType(), required=False),
    NestedField(7, "lng", DoubleType(), required=False),
    NestedField(8, "first_seen_at", TimestamptzType(), required=False),
    NestedField(9, "last_seen_at", TimestamptzType(), required=False),
)

# silver.bikes: inferred operational entity, NOT a globally trackable
# physical bike (PLAN.md note). POC granularity: one row per
# (city, operator_sk, rideable_type).
_BIKES_SCHEMA = Schema(
    NestedField(1, "bike_sk", LongType(), required=False),
    NestedField(2, "source_bike_id", StringType(), required=False),
    NestedField(3, "city", StringType(), required=False),
    NestedField(4, "operator_sk", LongType(), required=False),
    NestedField(5, "rideable_type", StringType(), required=False),
    NestedField(6, "first_seen_at", TimestamptzType(), required=False),
    NestedField(7, "last_seen_at", TimestamptzType(), required=False),
)

# silver.operators: static. Seeded from silver/config.OPERATORS.
_OPERATORS_SCHEMA = Schema(
    NestedField(1, "operator_sk", LongType(), required=False),
    NestedField(2, "operator_name", StringType(), required=False),
    NestedField(3, "city", StringType(), required=False),
    NestedField(4, "region", StringType(), required=False),
    NestedField(5, "launch_year", IntegerType(), required=False),
)

# ops.silver_manifest: tracks per (source_system, target_table) completions
# for idempotency on append-only writes and observability on MERGEs.
# max_ingestion_timestamp is the watermark used for incremental bronze reads:
# the next silver run for a source only processes bronze rows with
# ingestion_timestamp > this value.
_SILVER_MANIFEST_SCHEMA = Schema(
    NestedField(1, "manifest_id", LongType(), required=False),
    NestedField(2, "source_system", StringType(), required=False),
    NestedField(3, "target_table", StringType(), required=False),
    NestedField(4, "ts", TimestamptzType(), required=False),
    NestedField(5, "status", StringType(), required=False),
    NestedField(6, "rows_processed", LongType(), required=False),
    NestedField(7, "rows_quarantined", LongType(), required=False),
    NestedField(8, "retry_count", IntegerType(), required=False),
    NestedField(9, "max_ingestion_timestamp", TimestamptzType(), required=False),
)


def ensure_silver_tables() -> None:
    """Create silver namespace + all silver.* tables + ops.silver_manifest if missing."""
    catalog = _get_catalog()

    for ns in ("silver", "ops"):
        try:
            catalog.create_namespace(ns)
            log.info("Created namespace: %s", ns)
        except NamespaceAlreadyExistsError:
            pass

    for ident, schema, partition in (
        ("silver.trips", _TRIPS_SCHEMA, _TRIPS_PARTITION),
        ("silver.trips_quarantine", _QUARANTINE_SCHEMA, _QUARANTINE_PARTITION),
        ("silver.stations", _STATIONS_SCHEMA, None),
        ("silver.bikes", _BIKES_SCHEMA, None),
        ("silver.operators", _OPERATORS_SCHEMA, None),
        ("ops.silver_manifest", _SILVER_MANIFEST_SCHEMA, None),
    ):
        try:
            kwargs = {"identifier": ident, "schema": schema}
            if partition is not None:
                kwargs["partition_spec"] = partition
            catalog.create_table(**kwargs)
            log.info("Created table: %s", ident)
        except TableAlreadyExistsError:
            log.debug("Table already exists: %s", ident)

    # Schema evolution: add max_ingestion_timestamp to existing silver_manifest
    # tables that were created before this field was introduced.
    try:
        manifest_table = catalog.load_table("ops.silver_manifest")
        existing_names = {f.name for f in manifest_table.schema().fields}
        if "max_ingestion_timestamp" not in existing_names:
            with manifest_table.update_schema() as upd:
                upd.add_column("max_ingestion_timestamp", TimestamptzType())
            log.info("Added max_ingestion_timestamp column to ops.silver_manifest")
    except Exception as exc:
        log.warning("Could not evolve silver_manifest schema: %s", exc)
