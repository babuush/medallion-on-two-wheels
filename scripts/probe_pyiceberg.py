"""Smoke-test PyIceberg 0.9.x API surface used across DAGs + manifest exporter.

Run inside airflow container after image rebuild:
    docker compose exec airflow-scheduler python /opt/airflow/scripts/probe_pyiceberg.py

Exits 0 on success, non-zero with traceback on any API regression.
"""

from __future__ import annotations

import os
import sys
import traceback

import pyiceberg
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.expressions import And, EqualTo, GreaterThan
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import (
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)


def main() -> int:
    print(f"pyiceberg version: {pyiceberg.__version__}")

    rest_url = os.environ.get("ICEBERG_REST_URL", "http://iceberg-rest:8181")
    s3_endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")

    catalog = RestCatalog(
        name="lakehouse",
        **{
            "uri": rest_url,
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.path-style-access": "true",
        },
    )

    namespaces = catalog.list_namespaces()
    print(f"namespaces: {namespaces}")

    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "name", StringType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=3, field_id=1000, transform=MonthTransform(), name="ts_month"),
        PartitionField(source_id=1, field_id=1001, transform=IdentityTransform(), name="id_id"),
    )
    print(f"schema fields: {[f.name for f in schema.fields]}")
    print(f"spec fields: {[f.name for f in spec.fields]}")

    expr = And(EqualTo("id", 1), GreaterThan("ts", "2026-01-01T00:00:00"))
    print(f"expression: {expr}")

    for table_id in [
        ("ops", "ingest_manifest"),
        ("ops", "bronze_manifest"),
        ("ops", "silver_manifest"),
        ("ops", "pii_manifest"),
        ("ops", "gold_manifest"),
    ]:
        try:
            tbl = catalog.load_table(table_id)
            count = sum(1 for _ in tbl.scan().to_arrow().to_pylist())
            print(f"  {'.'.join(table_id)}: {count} rows")
        except NoSuchTableError:
            print(f"  {'.'.join(table_id)}: missing")

    print("PROBE OK")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
