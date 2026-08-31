"""Idempotent ingestion into the Iceberg bronze layer, with watermark-based
late-event routing -- the streaming-semantics proxy for this project (see
docs/adr/003). No Kafka/Kinesis needed to demonstrate the concept: a
persisted watermark (audit.watermarks) advances by `max(event_ts in this
batch) - allowed_lateness`; anything arriving with an event_ts before the
watermark active at the time is routed to bronze.late_events instead of
silently joining an already-closed window.
"""
import hashlib

import pandas as pd
import pyarrow as pa
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.types import BooleanType, DoubleType, LongType, StringType, TimestampType

from lakehouse import config
from lakehouse.iceberg_catalog import get_catalog, ensure_namespace

_EPOCH = pd.Timestamp("1970-01-01")


def _hash_row(row: dict) -> str:
    payload = "|".join(str(row.get(k, "")) for k in sorted(row.keys()) if k != "event_hash")
    return hashlib.sha256(payload.encode()).hexdigest()


def _infer_iceberg_type(series: pd.Series):
    if pd.api.types.is_bool_dtype(series):
        return BooleanType()
    if pd.api.types.is_integer_dtype(series):
        return LongType()
    if pd.api.types.is_float_dtype(series):
        return DoubleType()
    if pd.api.types.is_datetime64_any_dtype(series):
        return TimestampType()
    return StringType()


def _get_or_create_table(catalog, identifier, df: pd.DataFrame):
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        schema = pa.Table.from_pandas(df, preserve_index=False).schema
        return catalog.create_table(identifier, schema=schema)


def _existing_ids(table) -> set:
    if table.scan().to_arrow().num_rows == 0:
        return set()
    scanned = table.scan(selected_fields=("event_id",)).to_pandas()
    return set(scanned["event_id"].tolist())


def _existing_ids_across(catalog, identifiers) -> set:
    """Dedup must be checked against every bronze destination a row could
    land in, not just the one table.py happens to be writing to right now --
    otherwise reprocessing the same batch after the watermark has advanced
    reclassifies already-stored rows as newly-late and duplicates them into
    the other table (found while building this; see docs/adr/002)."""
    ids = set()
    for identifier in identifiers:
        try:
            table = catalog.load_table(identifier)
        except NoSuchTableError:
            continue
        ids |= _existing_ids(table)
    return ids


def append_events(df: pd.DataFrame, table_name: str, namespace: str = "bronze"):
    """Idempotent append: dedupes on event_id, evolves the schema if the
    incoming batch has columns the table doesn't have yet. Returns
    (n_appended, n_skipped_as_duplicate)."""
    if df.empty:
        return 0, 0

    catalog = get_catalog()
    ensure_namespace(catalog, namespace)
    identifier = f"{namespace}.{table_name}"

    df = df.copy()
    if "event_hash" not in df.columns:
        df["event_hash"] = df.apply(lambda r: _hash_row(r.to_dict()), axis=1)

    table = _get_or_create_table(catalog, identifier, df)

    current_fields = {f.name for f in table.schema().fields}
    new_cols = [c for c in df.columns if c not in current_fields]
    if new_cols:
        with table.update_schema() as update:
            for col in new_cols:
                update.add_column(col, _infer_iceberg_type(df[col]))
        table = catalog.load_table(identifier)
        print(f"    [SCHEMA] {identifier}: added column(s) {new_cols}")

    existing_ids = _existing_ids(table)
    before = len(df)
    df = df[~df["event_id"].isin(existing_ids)]
    skipped = before - len(df)
    if df.empty:
        print(f"    [SKIP] {identifier}: all {before} row(s) already present")
        return 0, skipped

    table_cols = [f.name for f in table.schema().fields]
    for col in table_cols:
        if col not in df.columns:
            df[col] = None
    df = df[table_cols]

    arrow_tbl = pa.Table.from_pandas(df, schema=table.schema().as_arrow(), preserve_index=False)
    table.append(arrow_tbl)
    print(f"    [APPEND] {identifier}: +{len(df)} row(s) ({skipped} already present, skipped)")
    return len(df), skipped


def get_last_watermark(con) -> pd.Timestamp:
    row = con.execute(
        "SELECT last_watermark FROM audit.watermarks WHERE stream_name = 'events'"
    ).fetchone()
    return pd.Timestamp(row[0]) if row else _EPOCH


def _set_watermark(con, value: pd.Timestamp):
    con.execute(
        """INSERT INTO audit.watermarks (stream_name, last_watermark) VALUES ('events', ?)
           ON CONFLICT (stream_name) DO UPDATE SET last_watermark = EXCLUDED.last_watermark""",
        [value],
    )


def run(events_df: pd.DataFrame, con):
    last_watermark = get_last_watermark(con)
    empty_result = {"watermark": last_watermark, "on_time_appended": 0, "late_appended": 0, "late_count": 0}
    if events_df.empty:
        return empty_result

    events_df = events_df.copy()
    catalog = get_catalog()
    ensure_namespace(catalog, "bronze")

    # Global dedup first, across every destination a row could already be
    # sitting in -- before splitting into on-time/late, not per-destination.
    already_seen = _existing_ids_across(catalog, ["bronze.events", "bronze.late_events"])
    events_df = events_df[~events_df["event_id"].isin(already_seen)]
    if events_df.empty:
        return empty_result

    event_ts = pd.to_datetime(events_df["event_ts"])
    is_late = event_ts < last_watermark
    on_time, late = events_df[~is_late], events_df[is_late]

    n_on_time, _ = append_events(on_time, "events")
    n_late, _ = append_events(late, "late_events")

    new_watermark = max(
        last_watermark,
        event_ts.max() - pd.Timedelta(minutes=config.ALLOWED_LATENESS_MINUTES),
    )
    _set_watermark(con, new_watermark)

    return {
        "watermark": new_watermark,
        "on_time_appended": n_on_time,
        "late_appended": n_late,
        "late_count": len(late),
    }
