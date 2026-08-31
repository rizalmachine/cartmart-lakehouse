"""Prints the daily funnel and late-data summary from the gold marts."""
from lakehouse import db


def run(con=None):
    own_con = con is None
    con = con or db.get_connection()
    try:
        print("\n=== Daily funnel (mart_daily_funnel) ===")
        print(con.execute(
            "SELECT * FROM analytics.mart_daily_funnel ORDER BY event_date, seller_tier, event_type"
        ).fetchdf().to_string(index=False))

        print("\n=== Late-data summary (mart_late_data_summary) ===")
        print(con.execute(
            "SELECT * FROM analytics.mart_late_data_summary ORDER BY event_date"
        ).fetchdf().to_string(index=False))
    finally:
        if own_con:
            con.close()
