"""
Assign rider_sk to every bronze.trips row for one source_system.

Pipeline:
  1. Read bronze.trips WHERE city = $city
  2. Read silver.riders WHERE home_city = $city (small, broadcast to driver)
  3. Pre-compute a power-law sampling table per rider_type so heavy users
     get repeated picks. Stored as a broadcast dict {type -> numpy array of
     rider_sk values, length K}.
  4. For each trip:
       - classify rider_type from (weekday, hour, member_casual)
       - look up rider_sk = type_table[hash(ride_id) % K]
  5. Write (ride_id, source_system, rider_sk) to silver.trip_rider_map
     (append, partitioned by source_system).

POC simplifications:
  - Behavior classifier is a deterministic decision tree, no probabilistic
    jitter. The downstream signal still varies because hash(ride_id)
    routes within each rider_type pool.
  - Station-consistency for commuters is deferred (PLAN.md mentions it
    as ideal). Adding it requires a multi-pass scan + per-rider station
    pinning, which is out of scope for the POC slice.

Usage:
    spark-submit /opt/spark_jobs/assign_riders_job.py \
        --source-system citibike_nyc \
        --city nyc
"""
from __future__ import annotations

import argparse
import sys

import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

BRONZE_TABLE = "lakehouse.bronze.trips"
RIDERS_TABLE = "lakehouse.silver.riders"
MAP_TABLE = "lakehouse.silver.trip_rider_map"

# Power-law sampling lookup size. K=100K is plenty of resolution for any
# POC city pool (<= 3000 riders) and keeps the broadcast tiny.
K = 100_000
POWER_LAW_ALPHA = 1.5

# Per-city seed offsets so different cities produce different draws.
CITY_SEED_OFFSET = {
    "nyc": 1, "jc": 2, "chicago": 3, "dc": 4, "sf": 5,
}


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--source-system", required=True)
    p.add_argument("--city", required=True)
    return p.parse_args()


def _build_power_law_tables(
    riders_by_type: dict[str, list[int]], city: str
) -> dict[str, np.ndarray]:
    """
    For each rider_type, produce a length-K array of rider_sk values where
    heavy-tail riders are over-represented per numpy.random.zipf.
    """
    rng = np.random.default_rng(seed=42 + CITY_SEED_OFFSET.get(city, 0))
    tables: dict[str, np.ndarray] = {}
    for rtype, sks in riders_by_type.items():
        if not sks:
            continue
        n = len(sks)
        # zipf returns >= 1, clip to [0, n-1]
        draws = rng.zipf(POWER_LAW_ALPHA, size=K) - 1
        draws = np.clip(draws, 0, n - 1)
        # Shuffle rider order so rider_sk[0] isn't always the heaviest.
        order = rng.permutation(n)
        sks_shuffled = np.array(sks, dtype=np.int64)[order]
        tables[rtype] = sks_shuffled[draws]
    return tables


def main() -> int:
    args = parse_args()
    source_system = args.source_system
    city = args.city

    spark = (
        SparkSession.builder
        .appName(f"assign_riders_{source_system}")
        .getOrCreate()
    )

    riders_df = (
        spark.table(RIDERS_TABLE)
        .where(F.col("home_city") == city)
        .select("rider_sk", "rider_type")
    )
    riders_rows = riders_df.collect()
    if not riders_rows:
        print(f"No riders found for home_city={city}; refusing to assign.", file=sys.stderr)
        spark.stop()
        return 2

    riders_by_type: dict[str, list[int]] = {}
    for r in riders_rows:
        riders_by_type.setdefault(r["rider_type"], []).append(int(r["rider_sk"]))

    tables = _build_power_law_tables(riders_by_type, city)
    bc_tables = spark.sparkContext.broadcast(
        {k: v.tolist() for k, v in tables.items()}
    )

    def classify_and_assign(ride_id: str, started_at_ts, member_casual: str | None) -> int | None:
        if ride_id is None or started_at_ts is None:
            return None
        weekday = started_at_ts.weekday() < 5
        hour = started_at_ts.hour
        mc = (member_casual or "").lower()
        if mc == "member":
            if weekday and 4 <= hour < 7:
                rtype = "fitness"
            else:
                rtype = "commuter"
        else:
            if not weekday or 10 <= hour < 17:
                rtype = "tourist"
            else:
                rtype = "casual"
        table = bc_tables.value.get(rtype)
        if not table:
            # No riders of preferred type, fall back to any non-empty pool.
            for cand in ("commuter", "casual", "tourist", "fitness"):
                if bc_tables.value.get(cand):
                    table = bc_tables.value[cand]
                    break
        if not table:
            return None
        idx = (hash(ride_id) & 0x7FFFFFFF) % len(table)
        return int(table[idx])

    assign_udf = F.udf(classify_and_assign, LongType())

    trips = (
        spark.table(BRONZE_TABLE)
        .where(F.col("city") == city)
        .select("ride_id", "started_at_ts", "member_casual")
    )

    mapped = (
        trips
        .withColumn("rider_sk", assign_udf("ride_id", "started_at_ts", "member_casual"))
        .where(F.col("rider_sk").isNotNull())
        .withColumn("source_system", F.lit(source_system))
        .select("ride_id", "source_system", "rider_sk")
    )

    # Anti-join existing mappings for this source to keep the run idempotent
    # in case a previous partial run left rows behind.
    try:
        existing = (
            spark.table(MAP_TABLE)
            .where(F.col("source_system") == source_system)
            .select("ride_id")
        )
        mapped = mapped.join(existing, on="ride_id", how="left_anti")
    except Exception:
        # Table may be empty / unread on first run; harmless.
        pass

    total = mapped.count()
    mapped.writeTo(MAP_TABLE).append()

    print(f"ASSIGN_RIDERS_RESULT source_system={source_system} rows={total} app_id={spark.sparkContext.applicationId}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
