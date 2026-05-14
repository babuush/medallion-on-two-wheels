from __future__ import annotations

import logging
import os

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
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


_RIDERS_SCHEMA = Schema(
    NestedField(1, "rider_sk", LongType(), required=False),
    NestedField(2, "first_name", StringType(), required=False),
    NestedField(3, "last_name", StringType(), required=False),
    NestedField(4, "email", StringType(), required=False),
    NestedField(5, "phone", StringType(), required=False),
    NestedField(6, "dob", DateType(), required=False),
    NestedField(7, "address", StringType(), required=False),
    NestedField(8, "payment_method", StringType(), required=False),
    NestedField(9, "card_last_four", StringType(), required=False),
    NestedField(10, "membership_tier", StringType(), required=False),
    NestedField(11, "signup_date", DateType(), required=False),
    NestedField(12, "home_city", StringType(), required=False),
    NestedField(13, "rider_type", StringType(), required=False),
)

# Partition by home_city so per-source assignment scans only the right slice.
_RIDERS_PARTITION = PartitionSpec(
    PartitionField(source_id=12, field_id=1000, transform=IdentityTransform(), name="home_city"),
)

_TRIP_RIDER_MAP_SCHEMA = Schema(
    NestedField(1, "ride_id", StringType(), required=False),
    NestedField(2, "source_system", StringType(), required=False),
    NestedField(3, "rider_sk", LongType(), required=False),
)

# Partition the map by source_system so each Spark assignment job writes to
# its own partition slice and downstream silver MERGE can filter cheaply.
_TRIP_RIDER_MAP_PARTITION = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="source_system"),
)

_PII_MANIFEST_SCHEMA = Schema(
    NestedField(1, "manifest_id", LongType(), required=False),
    NestedField(2, "source_system", StringType(), required=False),
    NestedField(3, "phase", StringType(), required=False),
    NestedField(4, "status", StringType(), required=False),
    NestedField(5, "ts", TimestamptzType(), required=False),
    NestedField(6, "row_count", LongType(), required=False),
    NestedField(7, "retry_count", IntegerType(), required=False),
)


def ensure_pii_tables() -> None:
    """Create silver + ops namespaces and silver.riders, silver.trip_rider_map, ops.pii_manifest if missing."""
    catalog = _get_catalog()

    for ns in ("silver", "ops"):
        try:
            catalog.create_namespace(ns)
            log.info("Created namespace: %s", ns)
        except NamespaceAlreadyExistsError:
            pass

    for ident, schema, partition in (
        ("silver.riders", _RIDERS_SCHEMA, _RIDERS_PARTITION),
        ("silver.trip_rider_map", _TRIP_RIDER_MAP_SCHEMA, _TRIP_RIDER_MAP_PARTITION),
        ("ops.pii_manifest", _PII_MANIFEST_SCHEMA, None),
    ):
        try:
            kwargs = {"identifier": ident, "schema": schema}
            if partition is not None:
                kwargs["partition_spec"] = partition
            catalog.create_table(**kwargs)
            log.info("Created table: %s", ident)
        except TableAlreadyExistsError:
            log.debug("Table already exists: %s", ident)
