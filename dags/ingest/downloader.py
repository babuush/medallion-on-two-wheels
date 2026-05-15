from __future__ import annotations

import hashlib
import io
import logging
import re
import shutil
import tempfile
import time
import zipfile
from pathlib import Path

import requests

log = logging.getLogger(__name__)

# Station/geo files bundled in some Divvy ZIPs — skip these
_SKIP_PATTERNS = re.compile(
    r"(Divvy_Stations|__MACOSX|\.DS_Store|\.xlsx|\.pdf|\.shp|\.dbf|\.prj|\.shx)",
    re.IGNORECASE,
)

# Typo normalization: (source_key, bad_substring, correct_substring)
_TYPO_FIXES: list[tuple[str, str, str]] = [
    ("citibike_jc", "citbike", "citibike"),        # JC-202207-citbike → citibike
    ("baywheels", "baywheeels", "baywheels"),       # 202211-baywheeels → baywheels
]


def download_zip(url: str, dest_dir: Path, max_attempts: int = 3) -> Path:
    """
    Stream-download a ZIP from `url` into `dest_dir` with Range-request
    resume and retry on transient network errors.

    If `dest` already has bytes (from a failed previous attempt within the
    same invocation), the download resumes from where it left off using
    an HTTP Range header. Servers that ignore Range (200 instead of 206)
    restart from the beginning. Retries up to max_attempts times with
    exponential backoff.
    """
    filename = url.split("/")[-1]
    dest = dest_dir / filename
    log.info("Downloading %s", url)

    for attempt in range(max_attempts):
        start_byte = dest.stat().st_size if dest.exists() else 0
        headers = {"Range": f"bytes={start_byte}-"} if start_byte else {}
        open_mode = "ab" if start_byte else "wb"

        try:
            with requests.get(url, stream=True, headers=headers, timeout=180) as resp:
                if start_byte and resp.status_code == 206:
                    log.info(
                        "Resuming %s from byte %d (attempt %d/%d)",
                        filename, start_byte, attempt + 1, max_attempts,
                    )
                elif resp.status_code in (200, 206):
                    if start_byte and resp.status_code == 200:
                        log.info("Server ignored Range header; restarting download of %s", filename)
                        open_mode = "wb"
                else:
                    resp.raise_for_status()

                with open(dest, open_mode) as fh:
                    for chunk in resp.iter_content(chunk_size=8 * 1024 * 1024):
                        fh.write(chunk)
            break

        except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ConnectionError) as exc:
            if attempt == max_attempts - 1:
                raise
            wait = 2 ** attempt
            log.warning(
                "Download of %s failed on attempt %d/%d (%s); retrying in %ds",
                filename, attempt + 1, max_attempts, exc, wait,
            )
            time.sleep(wait)

    log.info("Downloaded %s (%.1f MB)", filename, dest.stat().st_size / 1_048_576)
    return dest


def _normalize_csv_name(name: str, source_key: str) -> str:
    """Apply known typo fixes to extracted CSV filename."""
    for key, bad, good in _TYPO_FIXES:
        if key == source_key:
            name = name.replace(bad, good)
    return name


def _is_yearly_zip(filename: str) -> bool:
    """True if filename starts with a bare 4-digit year (e.g. '2020-citibike...')."""
    return bool(re.match(r"^\d{4}-", filename))


def _extract_from_zip(
    zf: zipfile.ZipFile,
    dest_dir: Path,
    source_key: str,
    seen: set[str],
) -> list[Path]:
    """
    Recursively extract CSV files from a ZIP (handles nested ZIPs).
    Skips non-data files. Normalizes filenames for known typos.
    `seen` prevents duplicate extraction of the same logical filename.
    """
    extracted: list[Path] = []

    for member in zf.infolist():
        base = Path(member.filename).name
        if not base or _SKIP_PATTERNS.search(member.filename):
            continue

        if member.filename.lower().endswith(".zip"):
            # Nested ZIP (e.g. yearly NYC ZIPs containing monthly ZIPs)
            with zf.open(member) as inner_bytes:
                with zipfile.ZipFile(io.BytesIO(inner_bytes.read())) as inner_zf:
                    extracted.extend(
                        _extract_from_zip(inner_zf, dest_dir, source_key, seen)
                    )
            continue

        if not member.filename.lower().endswith(".csv"):
            continue

        normalized = _normalize_csv_name(base, source_key)
        if normalized in seen:
            log.debug("Skipping duplicate: %s", normalized)
            continue
        seen.add(normalized)

        out_path = dest_dir / normalized
        with zf.open(member) as src, open(out_path, "wb") as dst:
            shutil.copyfileobj(src, dst)
        extracted.append(out_path)
        log.debug("Extracted: %s", normalized)

    return extracted


def extract_csvs(zip_path: Path, source_key: str) -> list[Path]:
    """
    Extract all data CSVs from a downloaded ZIP with source-specific quirk handling.

    Handles:
    - Yearly NYC ZIPs (2020-2023): flatten nested monthly CSVs
    - NYC 2024+ ZIPs: part1-partN.csv files
    - JC 202207 typo: 'citbike' → 'citibike'
    - Bay Wheels 202211 typo: 'baywheeels' → 'baywheels'
    - Nested ZIPs: recursed automatically
    - Duplicate folder entries: deduplicated by normalized filename

    Returns list of extracted CSV paths in a temp directory alongside the ZIP.
    """
    extract_dir = zip_path.parent / (zip_path.stem + "_extracted")
    extract_dir.mkdir(exist_ok=True)

    with zipfile.ZipFile(zip_path) as zf:
        csvs = _extract_from_zip(zf, extract_dir, source_key, seen=set())

    if not csvs:
        log.warning("No CSV files found in %s", zip_path.name)
    else:
        log.info("Extracted %d CSV(s) from %s", len(csvs), zip_path.name)

    return csvs


def compute_md5(file_path: Path) -> str:
    """Compute hex MD5 of a file."""
    h = hashlib.md5()
    with open(file_path, "rb") as fh:
        for chunk in iter(lambda: fh.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()
