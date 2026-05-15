from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from typing import Iterator

import requests

log = logging.getLogger(__name__)

_S3_NS = "http://s3.amazonaws.com/doc/2006-03-01/"


def _iter_keys(bucket_url: str) -> Iterator[str]:
    """Paginate through a public S3 bucket and yield all object keys."""
    params: dict[str, str] = {"list-type": "2", "max-keys": "1000"}
    while True:
        resp = requests.get(bucket_url, params=params, timeout=30)
        resp.raise_for_status()
        root = ET.fromstring(resp.text)

        for content in root.findall(f"{{{_S3_NS}}}Contents"):
            key_el = content.find(f"{{{_S3_NS}}}Key")
            if key_el is not None and key_el.text:
                yield key_el.text

        truncated = root.findtext(f"{{{_S3_NS}}}IsTruncated", "false")
        if truncated.lower() != "true":
            break

        token = root.findtext(f"{{{_S3_NS}}}NextContinuationToken")
        if not token:
            break
        params["continuation-token"] = token


def _extract_yyyymm(filename: str) -> int | None:
    """
    Extract numeric period from a bucket filename for range filtering.

    Returns a 6-digit yyyymm for monthly files, a synthetic yyyymm01 for
    yearly files (so 2020 → 202001), or None if unparseable.
    """
    # JC files: JC-202207-...
    jc = re.match(r"^JC-(\d{6})", filename)
    if jc:
        return int(jc.group(1))

    # Monthly: 202401-...
    monthly = re.match(r"^(\d{6})-", filename)
    if monthly:
        return int(monthly.group(1))

    # Yearly: 2020-... → treat as 202001 (include if year >= start_year)
    yearly = re.match(r"^(\d{4})-", filename)
    if yearly:
        return int(yearly.group(1)) * 100 + 1

    return None


def list_bucket_files(
    bucket_url: str,
    file_pattern: str,
    start_yyyymm: int,
) -> list[dict]:
    """
    List files in a public S3 bucket that match `file_pattern` and have a
    period >= `start_yyyymm`.

    Returns a list of dicts: {"key", "url", "filename", "yyyymm"}.
    """
    compiled = re.compile(file_pattern, re.IGNORECASE)
    results: list[dict] = []

    for key in _iter_keys(bucket_url):
        filename = key.split("/")[-1]  # strip any folder prefix

        if not compiled.search(filename):
            continue

        yyyymm = _extract_yyyymm(filename)
        if yyyymm is None or yyyymm < start_yyyymm:
            continue

        results.append(
            {
                "key": key,
                "url": f"{bucket_url.rstrip('/')}/{key}",
                "filename": filename,
                "yyyymm": yyyymm,
            }
        )

    log.info("Found %d matching files in %s", len(results), bucket_url)
    return results
