"""
SparkSubmitHook subclass that captures selected stdout lines from the
spark-submit process so DAG code can parse the result markers each Spark
job emits (e.g. ``BRONZE_LOAD_RESULT source_file=X rows=N``) and feed
real row counts into the ops.*_manifest tables.

Why subclass instead of re-running spark-submit via subprocess: the
provider's SparkSubmitHook handles the cluster connection URI,
URL-encoded scheme workaround, jar list, conf list, error handling, and
log routing. Reimplementing all of that to grab stdout would duplicate
material that already works in bronze_load and silver_transform. The
subclass simply tees lines into a small in-memory list while still
forwarding everything to the Airflow task logger.

Memory: the buffer only retains lines that contain one of the
configured prefixes (e.g. "_RESULT", "_WROTE"). Spark stdout is verbose,
so the prefix filter keeps the buffer bounded regardless of job size.
"""
from __future__ import annotations

from typing import Any, Iterable

from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook


class CapturingSparkSubmitHook(SparkSubmitHook):
    """
    SparkSubmitHook that also retains stdout lines matching the given
    prefixes. After submit() returns, ``self.captured`` holds the
    matching lines in emit order.
    """

    def __init__(
        self,
        *args: Any,
        capture_prefixes: Iterable[str] = (),
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._capture_prefixes: tuple[str, ...] = tuple(capture_prefixes)
        self.captured: list[str] = []

    def _process_spark_submit_log(self, itr: Any) -> None:  # type: ignore[override]
        prefixes = self._capture_prefixes
        captured = self.captured

        def teed():
            for raw in itr:
                line = raw.strip() if isinstance(raw, str) else str(raw).strip()
                if not prefixes or any(p in line for p in prefixes):
                    captured.append(line)
                yield raw

        super()._process_spark_submit_log(teed())


def parse_markers(lines: Iterable[str], prefix: str) -> list[dict[str, str]]:
    """
    For each line containing the given prefix, split the trailing
    ``key=value`` tokens into a dict. Tokens with no '=' are skipped.

    Example:
        line = "BRONZE_LOAD_RESULT source_file=foo.csv rows=42 app_id=app-1"
        parse_markers([line], "BRONZE_LOAD_RESULT")
        -> [{"source_file": "foo.csv", "rows": "42", "app_id": "app-1"}]
    """
    out: list[dict[str, str]] = []
    for line in lines:
        idx = line.find(prefix)
        if idx < 0:
            continue
        tail = line[idx + len(prefix):].strip()
        kv: dict[str, str] = {}
        for token in tail.split():
            if "=" not in token:
                continue
            k, v = token.split("=", 1)
            kv[k] = v
        if kv:
            out.append(kv)
    return out
