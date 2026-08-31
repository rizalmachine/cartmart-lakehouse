"""Analytics layer: dim_seller (SCD2), fct_events (point-in-time joined to
dim_seller), fct_sessions (derived by event-time gap, not the client-supplied
session_id -- see the module note below), and the gold marts. Bronze data is
read out of Iceberg via pyiceberg's own API (table.scan()), not queried
directly by DuckDB -- see docs/adr/005.
"""
import pandas as pd

from lakehouse import config, db
from lakehouse.scd2 import apply_scd2, resolve_scd2_key
from lakehouse.iceberg_catalog import get_catalog, table_exists

SELLER_TRACKED_COLS = ["tier"]


def _read_bronze(catalog, identifier):
    if not table_exists(catalog, identifier):
        return pd.DataFrame()
    return catalog.load_table(identifier).scan().to_pandas()


def _read_sellers():
    path = config.BASE_DIR / "data" / "sellers.csv"
    return pd.read_csv(path, parse_dates=["joined_at", "updated_at"])


def _build_sessions(events_df: pd.DataFrame) -> pd.DataFrame:
    """Sessions are derived independently from event-time gaps per user, not
    from the client-supplied session_id in the raw event -- a client's own
    session boundary is a hint, not ground truth (it can span a device sleep,
    or a client bug can never rotate it). 30-minute inactivity gap = new
    session, vectorized via groupby + shift, no row loops."""
    df = events_df.sort_values(["user_id", "event_ts"]).reset_index(drop=True)
    prev_ts = df.groupby("user_id")["event_ts"].shift(1)
    gap_minutes = (df["event_ts"] - prev_ts).dt.total_seconds() / 60
    is_new_session = prev_ts.isna() | (gap_minutes > config.SESSION_GAP_MINUTES)
    df["session_seq"] = is_new_session.groupby(df["user_id"]).cumsum()
    df["derived_session_key"] = df["user_id"].astype(str) + "-" + df["session_seq"].astype(str)

    sessions = df.groupby("derived_session_key").agg(
        user_id=("user_id", "first"),
        seller_key=("seller_key", "first"),
        session_start=("event_ts", "min"),
        session_end=("event_ts", "max"),
        n_events=("event_id", "count"),
        reached_checkout=("event_type", lambda s: bool((s == "checkout").any())),
        reached_order=("event_type", lambda s: bool((s == "order_paid").any())),
    ).reset_index()
    sessions["duration_seconds"] = (sessions["session_end"] - sessions["session_start"]).dt.total_seconds()
    return sessions


def _build_gold(con):
    funnel = con.execute("""
        SELECT
            CAST(f.event_ts AS DATE) AS event_date,
            d.tier AS seller_tier,
            f.event_type,
            COUNT(*) AS event_count
        FROM analytics.fct_events f
        JOIN analytics.dim_seller d ON f.seller_key = d.seller_key AND d.is_current = TRUE
        GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3
    """).fetchdf()
    con.register("_stage", funnel)
    con.execute("CREATE OR REPLACE TABLE analytics.mart_daily_funnel AS SELECT * FROM _stage")
    con.unregister("_stage")

    late_summary = con.execute("""
        SELECT
            CAST(event_ts AS DATE) AS event_date,
            COUNT(*) FILTER (WHERE is_late) AS late_count,
            COUNT(*) AS total_count,
            COUNT(*) FILTER (WHERE is_late) * 1.0 / NULLIF(COUNT(*), 0) AS late_pct
        FROM analytics.fct_events
        GROUP BY 1
        ORDER BY 1
    """).fetchdf()
    con.register("_stage", late_summary)
    con.execute("CREATE OR REPLACE TABLE analytics.mart_late_data_summary AS SELECT * FROM _stage")
    con.unregister("_stage")


def run(con=None, as_of=None):
    own_con = con is None
    con = con or db.get_connection()
    as_of = as_of or pd.Timestamp.now()
    try:
        sellers = _read_sellers()
        n_new, n_expired = apply_scd2(
            con, "dim_seller", "seller_key", "seller_code", sellers, SELLER_TRACKED_COLS, as_of
        )
        print(f"    [SCD2] dim_seller: {n_new} new version(s), {n_expired} expired")

        catalog = get_catalog()
        events = _read_bronze(catalog, "bronze.events")
        late_events = _read_bronze(catalog, "bronze.late_events")
        if not events.empty:
            events = events.assign(is_late=False)
        if not late_events.empty:
            late_events = late_events.assign(is_late=True)
        all_events = pd.concat([events, late_events], ignore_index=True)

        if all_events.empty:
            print("    [SKIP] no bronze events yet -- run data_gen.bootstrap then lakehouse ingest first")
            return {"fct_events_rows": 0, "fct_sessions_rows": 0}

        all_events = all_events.merge(sellers[["seller_id", "seller_code"]], on="seller_id", how="left")
        all_events = resolve_scd2_key(con, "dim_seller", "seller_key", "seller_code", all_events, "seller_code", "event_ts")

        fact_cols = ["event_id", "event_type", "event_ts", "user_id", "seller_key", "session_id", "is_late"]
        if "device" in all_events.columns:
            fact_cols.append("device")
        fct_events = all_events[fact_cols]
        con.register("_stage", fct_events)
        con.execute("CREATE OR REPLACE TABLE analytics.fct_events AS SELECT * FROM _stage")
        con.unregister("_stage")

        sessions = _build_sessions(all_events)
        con.register("_stage", sessions)
        con.execute("CREATE OR REPLACE TABLE analytics.fct_sessions AS SELECT * FROM _stage")
        con.unregister("_stage")

        _build_gold(con)

        return {"fct_events_rows": len(fct_events), "fct_sessions_rows": len(sessions)}
    finally:
        if own_con:
            con.close()
