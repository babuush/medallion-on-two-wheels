from __future__ import annotations

import logging
import os
import re
from pathlib import Path

import boto3
from botocore.client import Config

log = logging.getLogger(__name__)

_RAW_BUCKET = "raw"


def _get_client():
    # AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY injected by docker-compose
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def _extract_yyyymm(filename: str) -> int:
    """
    Parse yyyymm from a CSV filename.

    Handles:
    - '202401-citibike-tripdata-part1.csv' → 202401
    - 'JC-202207-citibike-tripdata.csv'    → 202207
    - '202301-divvy-tripdata.csv'          → 202301
    """
    # JC prefix
    jc = re.match(r"^JC-(\d{6})", filename)
    if jc:
        return int(jc.group(1))
    # Standard: leading 6-digit yyyymm
    m = re.match(r"^(\d{6})-", filename)
    if m:
        return int(m.group(1))
    raise ValueError(f"Cannot extract yyyymm from filename: {filename}")


def minio_key(source_key: str, csv_filename: str) -> str:
    """Build the MinIO object key: raw/{source}/{year}/{year-month}/{filename}"""
    yyyymm = _extract_yyyymm(csv_filename)
    year = yyyymm // 100
    month = yyyymm % 100
    return f"{source_key}/{year}/{year}-{month:02d}/{csv_filename}"


def upload_csv(local_path: Path, source_key: str) -> str:
    """
    Upload a CSV to the raw MinIO bucket.

    Returns the s3a:// path of the uploaded object.
    """
    client = _get_client()
    key = minio_key(source_key, local_path.name)
    log.info("Uploading %s → s3://%s/%s", local_path.name, _RAW_BUCKET, key)
    client.upload_file(str(local_path), _RAW_BUCKET, key)
    return f"s3a://{_RAW_BUCKET}/{key}"
