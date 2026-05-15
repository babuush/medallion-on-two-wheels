from __future__ import annotations

import logging
import os

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import (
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


# Bronze trips: 13 source columns kept as STRING (raw fidelity), 2 typed
# helpers for partitioning, 4 metadata columns. Append-only, immutable.
_BRONZE_TRIPS_SCHEMA = Schema(
    NestedField(1, "ride_id", StringType(), required=False),
    NestedField(2, "rideable_type", StringType(), required=False),
    NestedField(3, "started_at_raw", StringType(), required=False),
    NestedField(4, "started_at_ts", TimestamptzType(), required=False),
    NestedField(5, "ended_at_raw", StringType(), required=False),
    NestedField(6, "ended_at_ts", TimestamptzType(), required=False),
    NestedField(7, "start_station_name", StringType(), required=False),
    NestedField(8, "start_station_id", StringType(), required=False),
    NestedField(9, "end_station_name", StringType(), required=False),
    NestedField(10, "end_station_id", StringType(), required=False),
    NestedField(11, "start_lat", StringType(), required=False),
    NestedField(12, "start_lng", StringType(), required=False),
    NestedField(13, "end_lat", StringType(), required=False),
    NestedField(14, "end_lng", StringType(), required=False),
    NestedField(15, "member_casual", StringType(), required=False),
    NestedField(16, "city", StringType(), required=False),
    NestedField(17, "operator", StringType(), required=False),
    NestedField(18, "source_file", StringType(), required=False),
    NestedField(19, "ingestion_timestamp", TimestamptzType(), required=False),
)

# PARTITIONED BY (city, months(started_at_ts))
_BRONZE_TRIPS_PARTITION = PartitionSpec(
    PartitionField(source_id=16, field_id=1000, transform=IdentityTransform(), name="city"),
    PartitionField(source_id=4, field_id=1001, transform=MonthTransform(), name="started_at_month"),
)

_BRONZE_MANIFEST_SCHEMA = Schema(
    NestedField(1, "manifest_id", LongType(), required=False),
    NestedField(2, "source_system", StringType(), required=False),
    NestedField(3, "source_file", StringType(), required=False),
    NestedField(4, "minio_path", StringType(), required=False),
    NestedField(5, "load_timestamp", TimestamptzType(), required=False),
    NestedField(6, "processing_status", StringType(), required=False),
    NestedField(7, "retry_count", IntegerType(), required=False),
    NestedField(8, "row_count", LongType(), required=False),
    NestedField(9, "spark_app_id", StringType(), required=False),
)


def ensure_bronze_tables() -> None:
    """Create lakehouse.bronze namespace + bronze.trips + ops.bronze_manifest if missing."""
    catalog = _get_catalog()

    for ns in ("bronze", "ops"):
        try:
            catalog.create_namespace(ns)
            log.info("Created namespace: %s", ns)
        except NamespaceAlreadyExistsError:
            pass

    try:
        catalog.create_table(
            identifier="bronze.trips",
            schema=_BRONZE_TRIPS_SCHEMA,
            partition_spec=_BRONZE_TRIPS_PARTITION,
        )
        log.info("Created table: bronze.trips")
    except TableAlreadyExistsError:
        log.debug("Table already exists: bronze.trips")

    try:
        catalog.create_table(
            identifier="ops.bronze_manifest",
            schema=_BRONZE_MANIFEST_SCHEMA,
        )
        log.info("Created table: ops.bronze_manifest")
    except TableAlreadyExistsError:
        log.debug("Table already exists: ops.bronze_manifest")
