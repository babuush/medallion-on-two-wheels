from __future__ import annotations

import logging
import os

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.schema import Schema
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


_MANIFEST_SCHEMA = Schema(
    NestedField(1, "manifest_id", LongType(), required=False),
    NestedField(2, "filename", StringType(), required=False),
    NestedField(3, "source_system", StringType(), required=False),
    NestedField(4, "file_checksum", StringType(), required=False),
    NestedField(5, "file_size_bytes", LongType(), required=False),
    NestedField(6, "ingestion_timestamp", TimestamptzType(), required=False),
    NestedField(7, "processing_status", StringType(), required=False),
    NestedField(8, "retry_count", IntegerType(), required=False),
    NestedField(9, "row_count", LongType(), required=False),
)

_PIPELINE_RUNS_SCHEMA = Schema(
    NestedField(1, "run_id", LongType(), required=False),
    NestedField(2, "dag_run_id", StringType(), required=False),
    NestedField(3, "dag_name", StringType(), required=False),
    NestedField(4, "task_name", StringType(), required=False),
    NestedField(5, "started_at", TimestamptzType(), required=False),
    NestedField(6, "ended_at", TimestamptzType(), required=False),
    NestedField(7, "duration_seconds", DoubleType(), required=False),
    NestedField(8, "rows_processed", LongType(), required=False),
    NestedField(9, "rows_failed", LongType(), required=False),
    NestedField(10, "status", StringType(), required=False),
    NestedField(11, "error_message", StringType(), required=False),
)


def ensure_ops_tables() -> None:
    """Create ops.ingestion_manifest and ops.pipeline_runs if they don't exist."""
    catalog = _get_catalog()

    try:
        catalog.create_namespace("ops")
        log.info("Created namespace: ops")
    except NamespaceAlreadyExistsError:
        pass

    for identifier, schema in [
        ("ops.ingestion_manifest", _MANIFEST_SCHEMA),
        ("ops.pipeline_runs", _PIPELINE_RUNS_SCHEMA),
    ]:
        try:
            catalog.create_table(identifier=identifier, schema=schema)
            log.info("Created table: %s", identifier)
        except TableAlreadyExistsError:
            log.debug("Table already exists: %s", identifier)
