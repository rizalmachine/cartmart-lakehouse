"""DuckDB connection factory for the analytics layer (dims, facts, marts) and
cross-cutting run/watermark state. Bronze lives in Iceberg (see
iceberg_catalog.py) -- this is deliberately a separate store, not an attempt
to unify them at the SQL level (see docs/adr/005).
"""
import duckdb

from lakehouse import config

_SCHEMAS = ("analytics", "audit")

_AUDIT_TABLES = {
    "pipeline_runs": """
        CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
            run_id VARCHAR, step VARCHAR,
            start_time TIMESTAMP, end_time TIMESTAMP,
            status VARCHAR, error_message VARCHAR
        )
    """,
    "watermarks": """
        CREATE TABLE IF NOT EXISTS audit.watermarks (
            stream_name VARCHAR PRIMARY KEY,
            last_watermark TIMESTAMP
        )
    """,
}


def get_connection():
    config.DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(config.DUCKDB_PATH))
    for schema in _SCHEMAS:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for ddl in _AUDIT_TABLES.values():
        con.execute(ddl)
    return con
