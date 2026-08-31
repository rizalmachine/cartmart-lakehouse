import pytest

from lakehouse import config


@pytest.fixture
def isolated_paths(tmp_path, monkeypatch):
    # BASE_DIR governs where data_gen lands its CSVs (data_gen/bootstrap.py,
    # lakehouse/transform.py, and lakehouse/pipeline.py all re-read it fresh
    # at call time). ICEBERG_WAREHOUSE_DIR/DUCKDB_PATH are separate frozen
    # constants computed at config-import time, so they need their own
    # monkeypatch -- patching BASE_DIR alone would not redirect them.
    monkeypatch.setattr(config, "BASE_DIR", tmp_path)
    monkeypatch.setattr(config, "ICEBERG_WAREHOUSE_DIR", tmp_path / "data" / "iceberg_warehouse")
    monkeypatch.setattr(config, "DUCKDB_PATH", tmp_path / "data" / "warehouse.duckdb")


def _counts(con):
    return {
        "dim_seller": con.execute("SELECT COUNT(*) FROM analytics.dim_seller").fetchone()[0],
        "fct_events": con.execute("SELECT COUNT(*) FROM analytics.fct_events").fetchone()[0],
    }


def test_pipeline_runs_end_to_end_and_is_idempotent(isolated_paths):
    from data_gen import bootstrap
    from lakehouse import pipeline as pipeline_module, db

    bootstrap.bootstrap(wave=1, sessions=100, seed=1)
    assert pipeline_module.run() is True

    con = db.get_connection()
    first = _counts(con)
    con.close()
    assert first["dim_seller"] > 0 and first["fct_events"] > 0

    assert pipeline_module.run() is True  # no new source activity -- must be a true no-op

    con = db.get_connection()
    second = _counts(con)
    con.close()
    assert second == first


def test_wave_2_fires_schema_evolution_and_scd2_versioning(isolated_paths):
    from data_gen import bootstrap
    from lakehouse import pipeline as pipeline_module, db

    bootstrap.bootstrap(wave=1, sessions=100, seed=2)
    assert pipeline_module.run() is True

    con = db.get_connection()
    before = con.execute("SELECT COUNT(*) FROM analytics.dim_seller").fetchone()[0]
    con.close()

    bootstrap.bootstrap(wave=2, sessions=100, seed=2)
    assert pipeline_module.run() is True

    con = db.get_connection()
    try:
        after = con.execute("SELECT COUNT(*) FROM analytics.dim_seller").fetchone()[0]
        has_device = "device" in [
            r[0] for r in con.execute("DESCRIBE analytics.fct_events").fetchall()
        ]
        multi_version = con.execute("""
            SELECT COUNT(*) FROM (
                SELECT seller_code FROM analytics.dim_seller GROUP BY seller_code HAVING COUNT(*) > 1
            )
        """).fetchone()[0]
    finally:
        con.close()

    assert after > before  # some sellers got a fresh SCD2 version
    assert multi_version > 0
    assert has_device


def test_dry_run_makes_no_changes(isolated_paths):
    from data_gen import bootstrap
    from lakehouse import pipeline as pipeline_module, db

    bootstrap.bootstrap(wave=1, sessions=50, seed=3)
    assert pipeline_module.run(dry_run=True) is True

    con = db.get_connection()
    try:
        exists = con.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema='analytics' AND table_name='dim_seller'"
        ).fetchone()
        assert exists is None
    finally:
        con.close()
