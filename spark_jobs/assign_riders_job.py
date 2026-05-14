"""
Assign rider_sk to every bronze.trips row for one source_system.

Implementation: pure-arithmetic, single-stage map.

  rider_sk = sk_offset + abs(hash(ride_id)) % pool_size

where sk_offset and pool_size are passed in by the DAG (from pii.config).
The expression is evaluated entirely on the JVM, so:
  - no Python workers (avoids PYTHON_VERSION_MISMATCH against the
    apache/spark:3.5.4 Python 3.8 vs Airflow's 3.11)
  - no shuffle, no broadcast, no join (avoids SortMergeJoin skew on
    rider_type which has 4 distinct values, and Iceberg single-partition
    writer OOMs that SIGABRTed the 4 GB worker)

POC compromises:
  - Uniform-random assignment within the city's rider pool. The
    behavior-type correlation (commuters get morning weekday trips,
    tourists get weekend, etc.) is NOT enforced here. silver.riders
    still carries rider_type per PII spec, so downstream silver/gold
    layers can model behavior on the join. Re-enforcing it during
    assignment would require either a join with rider_type as a join
    key (skew OOM) or per-type array literals embedded in the plan
    (~3K literals); both are deferred to Step 5.5 hardening.
  - Station-consistency for commuters not enforced (PLAN.md mentions).

Usage:
    spark-submit /opt/spark_jobs/assign_riders_job.py \
        --source-system citibike_nyc \
        --city nyc \
        --sk-offset 1000000 \
        --pool-size 3000
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_TABLE = "lakehouse.bronze.trips"
MAP_TABLE = "lakehouse.silver.trip_rider_map"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--source-system", required=True)
    p.add_argument("--city", required=True)
    p.add_argument("--sk-offset", required=True, type=int)
    p.add_argument("--pool-size", required=True, type=int)
    return p.parse_args()


def main() -> int:
    args = parse_args()
    source_system = args.source_system
    city = args.city
    sk_offset = args.sk_offset
    pool_size = args.pool_size

    spark = (
        SparkSession.builder
        .appName(f"assign_riders_{source_system}")
        .getOrCreate()
    )

    mapped = (
        spark.table(BRONZE_TABLE)
        .where(F.col("city") == city)
        .where(F.col("ride_id").isNotNull())
        .select("ride_id")
        .withColumn(
            "rider_sk",
            (F.lit(sk_offset) + (F.abs(F.hash(F.col("ride_id"))) % F.lit(pool_size))).cast("long"),
        )
        .withColumn("source_system", F.lit(source_system))
        .select("ride_id", "source_system", "rider_sk")
    )

    # Cache once so count + write share a single scan of the source data.
    # Acceptable memory cost on the POC slice (18 M rows x 3 narrow cols,
    # Parquet-friendly schema fits in the 1.5 GB executor with spill).
    mapped = mapped.cache()
    rows = mapped.count()
    mapped.writeTo(MAP_TABLE).append()
    mapped.unpersist()

    print(
        f"ASSIGN_RIDERS_RESULT source_system={source_system} rows={rows} "
        f"app_id={spark.sparkContext.applicationId}"
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
