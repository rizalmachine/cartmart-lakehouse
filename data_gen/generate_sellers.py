"""Seller roster with periodic tier changes -- the SCD2 material for
dim_seller. Kept as a plain current-state CSV (not Iceberg): Iceberg's value
story in this project is the high-volume append-only clickstream, not a
~400-row lookup table -- see README.
"""
import random
from datetime import datetime, timedelta

import pandas as pd
from faker import Faker

from lakehouse import config


def generate_sellers(n=config.SELLERS, seed=config.SEED, as_of=None) -> pd.DataFrame:
    Faker.seed(seed)
    fake = Faker()
    rng = random.Random(seed)
    as_of = as_of or datetime.now()

    rows = []
    for i in range(1, n + 1):
        joined_at = as_of - timedelta(days=rng.randint(30, 900))
        rows.append({
            "seller_id": i,
            "seller_code": str(800000 + i),
            "seller_name": fake.company(),
            "tier": rng.choices(config.SELLER_TIERS, weights=[0.5, 0.35, 0.15])[0],
            "joined_at": joined_at,
            "updated_at": joined_at,
        })
    return pd.DataFrame(rows)


def promote_sellers(sellers_df: pd.DataFrame, seed=config.SEED, n_promotions=10, as_of=None) -> pd.DataFrame:
    """Simulates tier changes for a handful of sellers -- exercises
    dim_seller's SCD2 versioning on the next transform run."""
    as_of = as_of or datetime.now()
    rng = random.Random(seed + 1)
    tier_rank = {t: i for i, t in enumerate(config.SELLER_TIERS)}

    updated = sellers_df.copy()
    candidates = updated.sample(n=min(n_promotions, len(updated)), random_state=seed).index
    for idx in candidates:
        current_tier = updated.loc[idx, "tier"]
        higher_tiers = [t for t in config.SELLER_TIERS if tier_rank[t] > tier_rank[current_tier]]
        if higher_tiers:
            updated.loc[idx, "tier"] = rng.choice(higher_tiers)
            updated.loc[idx, "updated_at"] = as_of
    return updated
