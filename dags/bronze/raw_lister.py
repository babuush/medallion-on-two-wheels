from __future__ import annotations

import logging
import os

import boto3
from botocore.client import Config

log = logging.getLogger(__name__)


def _get_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def list_raw_csvs(bucket: str, prefix: str) -> list[dict]:
    """
    List every CSV under raw/<prefix>/ in MinIO.

    Returns one dict per object with the source filename (key basename),
    full key, and s3a path the Spark job can read.
    """
    client = _get_client()
    paginator = client.get_paginator("list_objects_v2")
    out: list[dict] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{prefix}/"):
        for obj in page.get("Contents", []):
            key: str = obj["Key"]
            if not key.lower().endswith(".csv"):
                continue
            out.append(
                {
                    "source_file": key.rsplit("/", 1)[-1],
                    "key": key,
                    "minio_path": f"s3a://{bucket}/{key}",
                    "size_bytes": obj["Size"],
                }
            )
    log.info("Listed %d CSVs under s3://%s/%s/", len(out), bucket, prefix)
    return out
