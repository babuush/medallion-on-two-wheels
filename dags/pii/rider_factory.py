"""
Faker-driven rider generator for a single city.

Produces a fully fabricated dim_riders slice for one home_city:
  - pool size from CITY_POOL_SIZE
  - rider_type mix per RIDER_TYPE_MIX (commuter / casual / tourist / fitness)
  - membership_tier derived from rider_type
  - rider_sk = CITY_SK_OFFSET[city] + i (globally unique without coordination)

Pure Python, no Spark. Written via pyiceberg append, which is cheap for
~5K POC rows.
"""
from __future__ import annotations

import logging
import random
import time
from datetime import date

import pyarrow as pa
from faker import Faker
from pyiceberg.exceptions import CommitFailedException

from pii.config import (
    CITY_POOL_SIZE,
    CITY_SK_OFFSET,
    RIDER_TYPE_MIX,
    RIDER_TYPE_TO_MEMBERSHIP,
    SEED_BASE,
)
from pii.manifest import PHASE_RIDERS, is_phase_done, write_pii_manifest_entry
from pii.setup_tables import _get_catalog as _catalog_factory

log = logging.getLogger(__name__)

_RIDERS_TABLE = "silver.riders"


def _rider_type_assignment(pool_size: int, rng: random.Random) -> list[str]:
    """Deterministic split of pool into rider_types per RIDER_TYPE_MIX."""
    counts = {t: int(pool_size * w) for t, w in RIDER_TYPE_MIX.items()}
    # Distribute the rounding remainder to the largest bucket.
    remainder = pool_size - sum(counts.values())
    if remainder:
        biggest = max(counts, key=lambda k: counts[k])
        counts[biggest] += remainder
    types: list[str] = []
    for t, n in counts.items():
        types.extend([t] * n)
    rng.shuffle(types)
    return types


_PAYMENT_METHODS = ("credit_card", "debit_card", "apple_pay", "google_pay")


def _fabricate_rider(
    rider_sk: int,
    rider_type: str,
    home_city: str,
    fake: Faker,
    rng: random.Random,
) -> dict:
    first = fake.first_name()
    last = fake.last_name()
    dob = fake.date_of_birth(minimum_age=16, maximum_age=80)
    signup = fake.date_between(start_date=date(2020, 1, 1), end_date=date(2026, 1, 1))
    return {
        "rider_sk": rider_sk,
        "first_name": first,
        "last_name": last,
        "email": f"{first}.{last}.{rider_sk}@{fake.free_email_domain()}".lower(),
        "phone": fake.phone_number(),
        "dob": dob,
        "address": fake.address().replace("\n", ", "),
        "payment_method": rng.choice(_PAYMENT_METHODS),
        "card_last_four": f"{rng.randint(0, 9999):04d}",
        "membership_tier": RIDER_TYPE_TO_MEMBERSHIP[rider_type],
        "signup_date": signup,
        "home_city": home_city,
        "rider_type": rider_type,
    }


def generate_riders_for_city(home_city: str) -> dict:
    """
    Generate the rider pool for one home_city and append to silver.riders.
    Idempotent via ops.pii_manifest (phase=riders_generated).

    Returns a small summary dict for Airflow XCom.
    """
    pool_size = CITY_POOL_SIZE.get(home_city)
    if pool_size is None:
        raise ValueError(f"Unknown home_city: {home_city}")

    # Use home_city as the manifest's source_system slot here, since rider
    # generation is per-city and not per-bronze-source (NYC and JC both feed
    # citibike but split into separate rider pools).
    manifest_key = f"city:{home_city}"
    if is_phase_done(manifest_key, PHASE_RIDERS):
        log.info("[%s] riders already generated, skipping.", home_city)
        return {"home_city": home_city, "status": "skipped", "pool_size": pool_size}

    seed = SEED_BASE + CITY_SK_OFFSET[home_city]
    rng = random.Random(seed)
    fake = Faker("en_US")
    fake.seed_instance(seed)

    types = _rider_type_assignment(pool_size, rng)
    sk_base = CITY_SK_OFFSET[home_city]

    riders = [
        _fabricate_rider(sk_base + i, types[i], home_city, fake, rng)
        for i in range(pool_size)
    ]

    record = pa.table(
        {
            "rider_sk": pa.array([r["rider_sk"] for r in riders], type=pa.int64()),
            "first_name": pa.array([r["first_name"] for r in riders], type=pa.string()),
            "last_name": pa.array([r["last_name"] for r in riders], type=pa.string()),
            "email": pa.array([r["email"] for r in riders], type=pa.string()),
            "phone": pa.array([r["phone"] for r in riders], type=pa.string()),
            "dob": pa.array([r["dob"] for r in riders], type=pa.date32()),
            "address": pa.array([r["address"] for r in riders], type=pa.string()),
            "payment_method": pa.array([r["payment_method"] for r in riders], type=pa.string()),
            "card_last_four": pa.array([r["card_last_four"] for r in riders], type=pa.string()),
            "membership_tier": pa.array([r["membership_tier"] for r in riders], type=pa.string()),
            "signup_date": pa.array([r["signup_date"] for r in riders], type=pa.date32()),
            "home_city": pa.array([r["home_city"] for r in riders], type=pa.string()),
            "rider_type": pa.array([r["rider_type"] for r in riders], type=pa.string()),
        }
    )

    catalog = _catalog_factory()
    table = catalog.load_table(_RIDERS_TABLE)

    max_retries = 30
    max_delay = 10.0
    for attempt in range(max_retries):
        try:
            table.append(record)
            break
        except CommitFailedException as exc:
            if attempt == max_retries - 1:
                write_pii_manifest_entry(
                    source_system=manifest_key,
                    phase=PHASE_RIDERS,
                    status="failed",
                    row_count=0,
                )
                raise
            delay = min(max_delay, random.uniform(0.5, 1.5) * (2 ** min(attempt, 4)))
            log.warning(
                "[%s] silver.riders commit conflict (attempt %d/%d), retrying in %.1fs",
                home_city, attempt + 1, max_retries, delay,
            )
            time.sleep(delay)

    write_pii_manifest_entry(
        source_system=manifest_key,
        phase=PHASE_RIDERS,
        status="success",
        row_count=pool_size,
    )
    log.info("[%s] generated %d riders -> silver.riders", home_city, pool_size)
    return {"home_city": home_city, "status": "success", "pool_size": pool_size}
