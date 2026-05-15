from __future__ import annotations

from typing import TypedDict

# Tiny POC pool sizes (~5K riders total). Real-world plan calls for ~495K,
# but POC favors fast Faker generation and trivial broadcast joins.
CITY_POOL_SIZE: dict[str, int] = {
    "nyc": 3000,
    "jc": 150,
    "chicago": 800,
    "dc": 600,
    "sf": 400,
}

# Per-city, riders split across 4 behavior archetypes.
# Sums to 1.0 within rounding.
RIDER_TYPE_ORDER: tuple[str, ...] = ("commuter", "casual", "tourist", "fitness")

RIDER_TYPE_MIX: dict[str, float] = {
    "commuter": 0.40,
    "casual": 0.35,
    "tourist": 0.15,
    "fitness": 0.10,
}

# Behavior -> membership tier. Commuters/fitness lean annual member,
# casual/tourist remain casual single-ride.
RIDER_TYPE_TO_MEMBERSHIP: dict[str, str] = {
    "commuter": "annual",
    "fitness": "annual",
    "casual": "monthly",
    "tourist": "casual",
}

# member_casual value emitted in bronze.member_casual -> rider_type pool.
# Membership tiers above collapse to either "member" or "casual".
RIDER_TYPE_TO_MEMBER_CASUAL: dict[str, str] = {
    "commuter": "member",
    "fitness": "member",
    "casual": "casual",
    "tourist": "casual",
}

# Per-city offset for rider_sk so keys are globally unique without
# coordinating a sequence across parallel generators.
CITY_SK_OFFSET: dict[str, int] = {
    "nyc": 1_000_000,
    "jc": 2_000_000,
    "chicago": 3_000_000,
    "dc": 4_000_000,
    "sf": 5_000_000,
}


class RiderTypeRange(TypedDict):
    start: int
    size: int


def rider_type_counts(pool_size: int) -> dict[str, int]:
    """Deterministic rider counts by behavior type for one city pool."""
    counts = {t: int(pool_size * RIDER_TYPE_MIX[t]) for t in RIDER_TYPE_ORDER}
    remainder = pool_size - sum(counts.values())
    if remainder:
        biggest = max(counts, key=lambda k: counts[k])
        counts[biggest] += remainder
    return counts


def rider_type_ranges(home_city: str) -> dict[str, RiderTypeRange]:
    """
    Contiguous rider_sk ranges by behavior type for a city.

    Keeping rider_sk blocks contiguous lets Spark assign trips into behavior
    pools with arithmetic only, avoiding joins, UDFs, and Python workers.
    """
    pool_size = CITY_POOL_SIZE[home_city]
    counts = rider_type_counts(pool_size)
    cursor = CITY_SK_OFFSET[home_city]
    ranges: dict[str, RiderTypeRange] = {}
    for rider_type in RIDER_TYPE_ORDER:
        size = counts[rider_type]
        ranges[rider_type] = {"start": cursor, "size": size}
        cursor += size
    return ranges


def format_rider_type_ranges(home_city: str) -> str:
    """CLI encoding consumed by spark_jobs/assign_riders_job.py."""
    ranges = rider_type_ranges(home_city)
    return ",".join(
        f"{rider_type}:{ranges[rider_type]['start']}:{ranges[rider_type]['size']}"
        for rider_type in RIDER_TYPE_ORDER
    )

# Source-system to city mapping (mirrors bronze.config.SOURCE_METADATA).
SOURCE_TO_CITY: dict[str, str] = {
    "citibike_nyc": "nyc",
    "citibike_jc": "jc",
    "divvy": "chicago",
    "capitalbikeshare": "dc",
    "baywheels": "sf",
}

# Power-law shape for trip-frequency weighting. Larger alpha = steeper
# decay = fewer heavy users. 1.5 gives a realistic long tail.
POWER_LAW_ALPHA: float = 1.5

# Random seed base. Per-city run = SEED_BASE + offset for reproducibility.
SEED_BASE: int = 42

RIDERS_TABLE = "lakehouse.silver.riders"
TRIP_RIDER_MAP_TABLE = "lakehouse.silver.trip_rider_map"
PII_MANIFEST_TABLE = "lakehouse.ops.pii_manifest"
