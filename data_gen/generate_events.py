"""Multi-wave clickstream event generator. Wave 1 omits `device` (the
schema-evolution trigger for wave 2+). A fraction of sessions are
deliberately late (event_ts well before the rest of the batch, simulating an
offline mobile client catching up) and a fraction of rows are deliberately
exact duplicates (same event_id twice) -- so idempotent-append and
watermark-based late routing both have real material to prove themselves
against. Rows are shuffled before returning: arrival order is not event_ts
order, same as a real stream.
"""
import random
import uuid
from datetime import datetime, timedelta

import pandas as pd

from lakehouse import config

DEVICES = ["ios", "android", "desktop"]
LATE_FRACTION = 0.05
DUPLICATE_FRACTION = 0.02
DROPOFF_BY_STAGE = [0.0, 0.35, 0.30, 0.35, 0.25]  # aligned to config.FUNNEL_ORDER


def generate_events(seller_ids, n_sessions=1500, seed=config.SEED, as_of=None, wave=1, window_hours=6) -> pd.DataFrame:
    rng = random.Random(seed + 10 * wave)
    as_of = as_of or datetime.now()
    window_start = as_of - timedelta(hours=window_hours)

    rows = []
    for _ in range(n_sessions):
        session_id = str(uuid.uuid4())
        user_id = f"user-{rng.randint(1, n_sessions * 3)}"
        seller_id = rng.choice(seller_ids)
        session_start = window_start + timedelta(
            seconds=rng.randint(0, int((as_of - window_start).total_seconds()))
        )
        if rng.random() < LATE_FRACTION:
            session_start = session_start - timedelta(hours=rng.randint(2, 8))

        t = session_start
        for stage_idx, stage in enumerate(config.FUNNEL_ORDER):
            if stage_idx > 0 and rng.random() < DROPOFF_BY_STAGE[stage_idx]:
                break
            t = t + timedelta(seconds=rng.randint(5, 180))
            row = {
                "event_id": str(uuid.uuid4()),
                "event_type": stage,
                "event_ts": t,
                "ingested_at": as_of,
                "user_id": user_id,
                "seller_id": seller_id,
                "session_id": session_id,
            }
            if wave >= 2:
                row["device"] = rng.choice(DEVICES)
            rows.append(row)

    df = pd.DataFrame(rows)

    n_dupes = int(len(df) * DUPLICATE_FRACTION)
    if n_dupes:
        dupes = df.sample(n=n_dupes, random_state=seed).copy()
        df = pd.concat([df, dupes], ignore_index=True)

    return df.sample(frac=1, random_state=seed).reset_index(drop=True)
