from __future__ import annotations

import logging
import os
import sys
import time
from typing import Iterable

import pandas as pd
from prometheus_client import Gauge, start_http_server
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError

log = logging.getLogger("manifest_exporter")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
)

INTERVAL = int(os.environ.get("EXPORTER_INTERVAL_SECONDS", "30"))
PORT = int(os.environ.get("EXPORTER_PORT", "9103"))


# Layer -> (table, row_count_col, timestamp_col, status_col, source_label_col)
LAYERS = {
    "ingest": (
        "ops.ingestion_manifest",
        "row_count",
        "ingestion_timestamp",
        "processing_status",
        "source_system",
    ),
    "bronze": (
        "ops.bronze_manifest",
        "row_count",
        "load_timestamp",
        "processing_status",
        "source_system",
    ),
    "pii": (
        "ops.pii_manifest",
        "row_count",
        "ts",
        "status",
        "source_system",
    ),
    "silver": (
        "ops.silver_manifest",
        "rows_processed",
        "ts",
        "status",
        "source_system",
    ),
    "gold": (
        "ops.gold_manifest",
        "rows_written",
        "ts",
        "status",
        "gold_table",
    ),
}


manifest_rows = Gauge(
    "lakehouse_manifest_rows",
    "Sum of row counts across manifest entries by layer/source/status.",
    ["layer", "source", "status"],
)
manifest_rows_quarantined = Gauge(
    "lakehouse_manifest_rows_quarantined",
    "Sum of silver rows_quarantined by source_system.",
    ["source_system"],
)
manifest_last_success_ts = Gauge(
    "lakehouse_manifest_last_success_timestamp_seconds",
    "Epoch seconds of last successful manifest entry per layer/source.",
    ["layer", "source"],
)
manifest_status_total = Gauge(
    "lakehouse_manifest_status_total",
    "Count of manifest entries per layer/source/status (DAG success-rate proxy).",
    ["layer", "source", "status"],
)
gold_rows = Gauge(
    "lakehouse_gold_rows",
    "Latest gold rows_written per (gold_table, city).",
    ["gold_table", "city"],
)
exporter_up = Gauge(
    "lakehouse_manifest_exporter_up",
    "1 if last poll cycle completed without fatal error.",
)
exporter_poll_errors = Gauge(
    "lakehouse_manifest_exporter_poll_errors",
    "Number of layers that failed to load in the last poll.",
)


_missing_warned: set[str] = set()


def _catalog() -> RestCatalog:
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


def _scan(catalog: RestCatalog, table_name: str) -> pd.DataFrame | None:
    try:
        table = catalog.load_table(table_name)
        return table.scan().to_pandas()
    except NoSuchTableError:
        if table_name not in _missing_warned:
            log.info("Table %s not found yet; emitting zero values.", table_name)
            _missing_warned.add(table_name)
        return None


def _reset_all() -> None:
    manifest_rows.clear()
    manifest_rows_quarantined.clear()
    manifest_last_success_ts.clear()
    manifest_status_total.clear()
    gold_rows.clear()


def _emit_layer(
    layer: str,
    df: pd.DataFrame,
    row_col: str,
    ts_col: str,
    status_col: str,
    source_col: str,
) -> None:
    if df.empty:
        return

    # Sum rows + count entries grouped by (source, status)
    grouped = df.groupby([source_col, status_col], dropna=False)
    for (source, status), sub in grouped:
        source_label = "" if pd.isna(source) else str(source)
        status_label = "" if pd.isna(status) else str(status)
        rows_sum = int(pd.to_numeric(sub[row_col], errors="coerce").fillna(0).sum())
        manifest_rows.labels(layer=layer, source=source_label, status=status_label).set(rows_sum)
        manifest_status_total.labels(
            layer=layer, source=source_label, status=status_label
        ).set(len(sub))

    # Last success timestamp per source
    success = df[df[status_col] == "success"]
    if not success.empty:
        ts = pd.to_datetime(success[ts_col], utc=True, errors="coerce")
        epoch = (ts - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds()
        success = success.assign(_ts_epoch=epoch)
        for source, sub in success.groupby(source_col, dropna=False):
            source_label = "" if pd.isna(source) else str(source)
            latest = float(sub["_ts_epoch"].max())
            if latest == latest:  # not NaN
                manifest_last_success_ts.labels(layer=layer, source=source_label).set(latest)


def _emit_silver_quarantine(df: pd.DataFrame) -> None:
    if df.empty or "rows_quarantined" not in df.columns:
        return
    grouped = df.groupby("source_system", dropna=False)["rows_quarantined"].sum()
    for source, total in grouped.items():
        source_label = "" if pd.isna(source) else str(source)
        manifest_rows_quarantined.labels(source_system=source_label).set(int(total or 0))


def _emit_gold_per_city(df: pd.DataFrame) -> None:
    if df.empty:
        return
    success = df[df["status"] == "success"]
    if success.empty:
        return
    # Latest per (gold_table, city) by ts
    success = success.copy()
    success["ts"] = pd.to_datetime(success["ts"], utc=True, errors="coerce")
    latest = success.sort_values("ts").groupby(["gold_table", "city"]).tail(1)
    for _, row in latest.iterrows():
        gold_rows.labels(
            gold_table=str(row["gold_table"]),
            city=str(row["city"]),
        ).set(int(row.get("rows_written") or 0))


def poll_once() -> None:
    _reset_all()
    catalog = _catalog()
    errors = 0
    for layer, (table_name, row_col, ts_col, status_col, source_col) in LAYERS.items():
        try:
            df = _scan(catalog, table_name)
            if df is None:
                continue
            _emit_layer(layer, df, row_col, ts_col, status_col, source_col)
            if layer == "silver":
                _emit_silver_quarantine(df)
            if layer == "gold":
                _emit_gold_per_city(df)
        except Exception as exc:
            errors += 1
            log.warning("Failed to read layer %s (%s): %s", layer, table_name, exc)
    exporter_poll_errors.set(errors)
    exporter_up.set(0 if errors == len(LAYERS) else 1)


def main(layers: Iterable[str] = LAYERS.keys()) -> None:
    log.info("Starting manifest exporter on :%d (interval=%ds)", PORT, INTERVAL)
    start_http_server(PORT)
    while True:
        start = time.monotonic()
        try:
            poll_once()
            log.debug("poll complete in %.2fs", time.monotonic() - start)
        except Exception as exc:
            log.exception("poll cycle failed: %s", exc)
            exporter_up.set(0)
        sleep_for = max(1.0, INTERVAL - (time.monotonic() - start))
        time.sleep(sleep_for)


if __name__ == "__main__":
    main()
