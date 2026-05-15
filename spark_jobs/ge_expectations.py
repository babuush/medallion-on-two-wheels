"""
Great Expectations validation layer for the silver load pipeline.

Wraps the classified Spark DataFrame (already cache()'d by silver_load_job)
in a SparkDFDataset, runs named expectations that mirror the Spark when/otherwise
quality rules, renders HTML data-docs, and uploads results to MinIO ge-docs bucket.

GE is advisory: validation failures are logged but never raise. The Spark-based
critical/warning split in silver_load_job.py handles row diversion; GE adds the
named expectation suite, checkpoint result JSON, and HTML quality report.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger(__name__)

_MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
_AWS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "")
_AWS_SECRET = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
_GE_BUCKET = "ge-docs"

VALID_MEMBER_CASUAL = ["member", "casual"]
VALID_RIDEABLE_TYPE = ["classic_bike", "electric_bike", "docked_bike"]
MAX_DURATION_MIN = 720.0
MIN_STATION_COUNT = 10


def _boto_client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=_MINIO_ENDPOINT,
        aws_access_key_id=_AWS_KEY,
        aws_secret_access_key=_AWS_SECRET,
        region_name="us-east-1",
    )


def _upload(s3, key: str, body: str, content_type: str) -> None:
    try:
        s3.put_object(
            Bucket=_GE_BUCKET,
            Key=key,
            Body=body.encode("utf-8"),
            ContentType=content_type,
        )
        log.info("GE upload: s3://%s/%s", _GE_BUCKET, key)
    except Exception as exc:
        log.warning("GE upload failed for %s: %s", key, exc)


def _render_html(validation_result: Any) -> str:
    try:
        from great_expectations.render.renderer import ValidationResultsPageRenderer
        from great_expectations.render.view import DefaultJinjaPageView

        rendered = ValidationResultsPageRenderer().render(validation_result)
        return DefaultJinjaPageView().render(rendered)
    except Exception as exc:
        log.warning("GE HTML render failed: %s", exc)
        return f"<html><body><pre>GE render error: {exc}</pre></body></html>"


def run_ge_validation(df: Any, source_system: str, city: str) -> None:
    """
    Run GE expectations on `df` (the classified silver DF, already cached).
    Uploads ValidationResult JSON + HTML to MinIO ge-docs bucket.
    Never raises: all errors are logged as warnings.
    """
    from great_expectations.dataset import SparkDFDataset

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    ge_df = SparkDFDataset(df)

    # Critical-level: these correspond to rows diverted to trips_quarantine.
    ge_df.expect_column_values_to_not_be_null("ride_id", meta={"severity": "critical"})
    ge_df.expect_column_values_to_not_be_null("started_at", meta={"severity": "critical"})
    ge_df.expect_column_values_to_not_be_null("ended_at", meta={"severity": "critical"})
    # Temporal constraint: ended_at > started_at
    ge_df.expect_column_pair_values_A_to_be_greater_than_B(
        "ended_at", "started_at", or_equal=False,
        meta={"severity": "critical"},
    )

    # Warning-level: rows kept in silver.trips with rule name in quality_warnings.
    ge_df.expect_column_values_to_be_between(
        "trip_duration_minutes",
        min_value=0.0001,
        max_value=MAX_DURATION_MIN,
        meta={"severity": "warning"},
    )
    ge_df.expect_column_values_to_be_in_set(
        "member_casual", VALID_MEMBER_CASUAL,
        meta={"severity": "warning"},
    )
    ge_df.expect_column_values_to_be_in_set(
        "rideable_type", VALID_RIDEABLE_TYPE,
        meta={"severity": "warning"},
    )
    ge_df.expect_column_values_to_not_be_null(
        "start_station_name", mostly=0.95,
        meta={"severity": "warning"},
    )
    ge_df.expect_column_values_to_not_be_null(
        "end_station_name", mostly=0.95,
        meta={"severity": "warning"},
    )

    # Info-level aggregate expectations (not row-level).
    ge_df.expect_column_unique_value_count_to_be_between(
        "start_station_id", min_value=MIN_STATION_COUNT,
        meta={"severity": "info"},
    )
    # Stricter member_casual ratio check as distribution signal.
    ge_df.expect_column_values_to_be_in_set(
        "member_casual", VALID_MEMBER_CASUAL, mostly=0.98,
        meta={"severity": "info"},
    )

    validation_result = ge_df.validate()

    stats = validation_result.statistics
    n_evaluated = stats.get("evaluated_expectations", 0)
    n_success = stats.get("successful_expectations", 0)
    n_failed = n_evaluated - n_success
    overall_success = validation_result.success

    print(
        f"GE_RESULT source_system={source_system} city={city} "
        f"passed={n_success} failed={n_failed} total={n_evaluated} "
        f"success={overall_success} run_id={run_id}"
    )

    if n_failed:
        failed_names = [
            r.expectation_config.expectation_type
            for r in validation_result.results
            if not r.success
        ]
        log.warning(
            "GE [%s/%s] %d/%d expectations failed: %s",
            source_system, city, n_failed, n_evaluated, failed_names,
        )

    # Upload results to MinIO.
    try:
        s3 = _boto_client()

        result_json = json.dumps(validation_result.to_json_dict(), indent=2, default=str)
        _upload(
            s3,
            f"validations/{source_system}/{run_id}.json",
            result_json,
            "application/json",
        )

        html = _render_html(validation_result)
        _upload(
            s3,
            f"data_docs/{source_system}/latest.html",
            html,
            "text/html",
        )
        _upload(
            s3,
            f"data_docs/{source_system}/{run_id}.html",
            html,
            "text/html",
        )
    except Exception as exc:
        log.warning("GE MinIO upload skipped: %s", exc)
