from datetime import datetime, timedelta

import pandas as pd
import pytest

from lakehouse import config, db, ingest
from lakehouse.iceberg_catalog import get_catalog


@pytest.fixture
def isolated_paths(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ICEBERG_WAREHOUSE_DIR", tmp_path / "iceberg_warehouse")
    monkeypatch.setattr(config, "DUCKDB_PATH", tmp_path / "warehouse.duckdb")


def _sample_events(n=5, start=None, event_ids=None):
    start = start or datetime(2026, 1, 1, 12, 0, 0)
    return pd.DataFrame([
        {
            "event_id": (event_ids[i] if event_ids else f"evt-{i}"),
            "event_type": "page_view",
            "event_ts": start + timedelta(minutes=i),
            "ingested_at": start,
            "user_id": f"user-{i % 2}",
            "seller_id": 1,
            "session_id": "sess-1",
        }
        for i in range(n)
    ])


def test_replaying_the_same_batch_is_a_true_noop(isolated_paths):
    con = db.get_connection()
    df = _sample_events()
    r1 = ingest.run(df, con)
    r2 = ingest.run(df, con)
    r3 = ingest.run(df, con)
    con.close()

    assert r1["on_time_appended"] == 5
    assert (r2["on_time_appended"], r2["late_appended"]) == (0, 0)
    assert (r3["on_time_appended"], r3["late_appended"]) == (0, 0)


def test_schema_evolution_does_not_touch_existing_rows(isolated_paths):
    con = db.get_connection()
    ingest.run(_sample_events(n=3), con)

    wave2 = _sample_events(n=2, start=datetime(2026, 1, 1, 13, 0, 0), event_ids=["evt-new-1", "evt-new-2"])
    wave2["device"] = "ios"
    ingest.run(wave2, con)
    con.close()

    all_rows = get_catalog().load_table("bronze.events").scan().to_pandas().set_index("event_id")
    assert len(all_rows) == 5
    assert pd.isna(all_rows.loc["evt-0", "device"])
    assert all_rows.loc["evt-new-1", "device"] == "ios"


def test_late_event_is_routed_not_dropped_or_duplicated(isolated_paths):
    con = db.get_connection()
    ingest.run(_sample_events(n=3, start=datetime(2026, 1, 1, 12, 0, 0)), con)  # watermark -> ~11:32

    late_batch = _sample_events(n=1, start=datetime(2026, 1, 1, 10, 0, 0), event_ids=["evt-late-1"])
    result = ingest.run(late_batch, con)
    con.close()

    assert result == {"watermark": result["watermark"], "on_time_appended": 0, "late_appended": 1, "late_count": 1}

    catalog = get_catalog()
    late_ids = catalog.load_table("bronze.late_events").scan().to_pandas()["event_id"].tolist()
    on_time_ids = catalog.load_table("bronze.events").scan().to_pandas()["event_id"].tolist()
    assert "evt-late-1" in late_ids
    assert "evt-late-1" not in on_time_ids


def test_replaying_after_watermark_advances_does_not_duplicate_into_the_other_table(isolated_paths):
    """Regression: dedup must be checked across every bronze destination, not
    per-table -- otherwise reprocessing the same on-time batch after the
    watermark has moved on re-files it into late_events as a duplicate."""
    con = db.get_connection()
    batch = _sample_events(n=3, start=datetime(2026, 1, 1, 12, 0, 0))
    ingest.run(batch, con)

    # A later batch pushes the watermark well past the first batch's own event_ts range.
    ingest.run(_sample_events(n=2, start=datetime(2026, 1, 2, 12, 0, 0), event_ids=["evt-x", "evt-y"]), con)

    # Replaying the ORIGINAL (now provably "late" relative to the new watermark) batch again.
    result = ingest.run(batch, con)
    con.close()

    assert result == {"watermark": result["watermark"], "on_time_appended": 0, "late_appended": 0, "late_count": 0}
    catalog = get_catalog()
    assert catalog.load_table("bronze.events").scan().to_arrow().num_rows == 5
    late_table_exists = ("bronze", "late_events") in [tuple(t) for t in catalog.list_tables("bronze")]
    if late_table_exists:
        assert catalog.load_table("bronze.late_events").scan().to_arrow().num_rows == 0
