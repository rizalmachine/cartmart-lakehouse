"""Entry point: `python -m data_gen.bootstrap [--wave N] [--sessions N] [--seed N] [--force]`

Wave 1 (default): seeds the seller roster + a first wave of events (no
`device` field). Wave 2+: promotes a handful of sellers to a higher tier
(SCD2 material) and generates a fresh wave of events that includes `device`
(the schema-evolution trigger). Landed as CSVs under data/, the same
landed-file handoff shape Porto uses -- lakehouse.pipeline's ingest step
reads them from there.
"""
import argparse

import pandas as pd

from lakehouse import config
from data_gen.generate_sellers import generate_sellers, promote_sellers
from data_gen.generate_events import generate_events

def bootstrap(wave=1, sessions=1500, seed=config.SEED, force=False):
    # Computed at call time, not import time -- config.BASE_DIR must be
    # re-read fresh here so tests can monkeypatch it (see tests/test_pipeline_e2e.py).
    sellers_path = config.BASE_DIR / "data" / "sellers.csv"
    sellers_path.parent.mkdir(parents=True, exist_ok=True)
    events_path = config.BASE_DIR / "data" / f"_events_wave{wave}.csv"

    if wave == 1 and sellers_path.exists() and not force:
        print("[SKIP] wave 1 already bootstrapped (data/sellers.csv exists) -- use --force to regenerate")
        return None

    if wave == 1:
        sellers = generate_sellers(seed=seed)
    else:
        if not sellers_path.exists():
            raise FileNotFoundError("no data/sellers.csv yet -- run wave 1 first")
        sellers = pd.read_csv(sellers_path, parse_dates=["joined_at", "updated_at"])
        sellers = promote_sellers(sellers, seed=seed)

    sellers.to_csv(sellers_path, index=False)
    print(f"[OK] wave {wave}: {len(sellers)} sellers -> {sellers_path}")

    events = generate_events(sellers["seller_id"].tolist(), n_sessions=sessions, seed=seed, wave=wave)
    events.to_csv(events_path, index=False)
    print(f"[OK] wave {wave}: {len(events)} events -> {events_path}")
    return events_path


def main():
    parser = argparse.ArgumentParser(description="Generate CartMart demo data")
    parser.add_argument("--wave", type=int, default=1)
    parser.add_argument("--sessions", type=int, default=1500)
    parser.add_argument("--seed", type=int, default=config.SEED)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    bootstrap(wave=args.wave, sessions=args.sessions, seed=args.seed, force=args.force)


if __name__ == "__main__":
    main()
