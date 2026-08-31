# CartMart Lakehouse: idempotent clickstream ingestion on real Iceberg

> Fictional company, 100% synthetic data. A scaled-down build of a clickstream
> lakehouse pattern from my own project roadmap, done as a portfolio piece:
> real Apache Iceberg locally, no AWS or Docker required to run it.

A small standalone pipeline demonstrating the two things a warehouse-only
portfolio can't show: a real open table format lake layer (schema evolution,
time travel, ACID commits), and streaming-style event-time handling
(watermarks, late data) without needing Kafka or Kinesis running.

## Why it's interesting

- **Real Apache Iceberg, not a folder of CSVs pretending to be a lake.**
  `lakehouse/iceberg_catalog.py` uses pyiceberg with a local SQLite catalog:
  genuine `table.append()`, genuine schema evolution
  (`update_schema().add_column()`), genuine time travel
  (`table.scan(snapshot_id=...)`). The upgrade path to AWS Glue Catalog + S3
  is a config swap, not a rewrite (ADR-001).
- **A cross-library Windows bug found, diagnosed, and routed around, not
  hidden.** DuckDB's `iceberg_scan()` and pyiceberg's writer disagree about
  Windows file URI syntax in two different, mutually incompatible ways,
  confirmed by three direct spikes before writing a line of pipeline code.
  ADR-005 documents exactly why bronze reads go through pyiceberg's own API
  instead.
- **Idempotent append with a real regression test for a real bug.** The
  first cut deduped `event_id` per destination table; replaying a batch
  after the watermark advanced past it re-filed already-stored rows into
  `late_events` as duplicates. Fixed to dedupe across every bronze
  destination up front; `tests/test_ingest.py::test_replaying_after_watermark_advances_does_not_duplicate_into_the_other_table`
  guards it.
- **Watermark-based late-event routing, the streaming-semantics proxy.** A
  persisted, monotonically-advancing watermark routes stale-event-time rows
  to a real side table instead of silently corrupting an already-closed
  window, or silently dropping them. `mart_late_data_summary` reports how
  much data missed its window, by day.
- **Sessions derived from event-time gaps, not trusted from the client.** A
  client-reported session ID is a hint, not ground truth. `fct_sessions` is
  built independently via a 30-minute inactivity gap, vectorized with
  `groupby` and `shift`, no row loops.

## Stack

Python, pandas, DuckDB (analytics layer), pyiceberg (bronze lake layer,
local SQLite catalog), Faker, pytest. Zero AWS dependency, zero Docker.

## Quickstart

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python -m data_gen.bootstrap                # wave 1: sellers + first event wave (no `device` field yet)
python -m lakehouse.pipeline --dry-run
python -m lakehouse.pipeline                # ingest -> transform -> report

python -m data_gen.bootstrap --wave 2       # promotes sellers, introduces `device`
python -m lakehouse.pipeline                # schema evolution + new SCD2 versions, live

pytest tests/ -q
```

## Architecture

```
data_gen/ --lands--> data/sellers.csv, data/_events_wave*.csv
                                    |
                         (ingest.py, watermark check)
                                    |
                    +---------------+---------------+
                    v                               v
        bronze.events (Iceberg)          bronze.late_events (Iceberg)
                    |                               |
                    +---------------+---------------+
                                    v
                      (transform.py, via pyiceberg scan)
                                    |
                +-------------------+-------------------+
                v                                       v
        analytics.dim_seller (SCD2)          analytics.fct_events, fct_sessions
                                    |
                                    v
                analytics.mart_daily_funnel, mart_late_data_summary
```

`lakehouse/pipeline.py` orchestrates `ingest -> transform -> report` with a
CLI: `--skip-ingest`, `--only-report`, `--step`, `--dry-run`. Every step logs
to `audit.pipeline_runs`.

## Project layout

- `lakehouse/config.py`: single source of configuration (paths, seed, allowed lateness)
- `lakehouse/iceberg_catalog.py`: local Iceberg catalog factory, the AWS-swap point
- `lakehouse/ingest.py`: idempotent append plus watermark-based late routing into Iceberg
- `lakehouse/scd2.py`: SCD2 machinery, reused as-is from terrapath-migration
- `lakehouse/transform.py`: bronze (via pyiceberg) into dims, facts, sessions, marts
- `lakehouse/report.py`: prints the funnel and late-data summary
- `lakehouse/pipeline.py`: CLI orchestrator
- `data_gen/`: multi-wave synthetic event and seller generation
- `docs/adr/`: why things are built this way

## Tests

```bash
pytest tests/ -q
```

15 tests: idempotent-append replay (including the cross-table duplicate
regression above), schema evolution leaving existing rows untouched,
late-event routing, the SCD2 suite reused from terrapath-migration,
sessionization boundary behavior, and a full end-to-end run proving
idempotency, wave-2 schema evolution, SCD2 versioning, and a true no-op
dry-run.

## Docs

- [ADR-001: Real Apache Iceberg locally, no AWS or Docker required](docs/adr/001-real-iceberg-locally.md)
- [ADR-002: Idempotent append by dedupe-before-write, plus a content hash](docs/adr/002-idempotent-append.md)
- [ADR-003: Watermark-based late-event routing](docs/adr/003-watermark-late-routing.md)
- [ADR-004: dim_seller reuses terrapath-migration's SCD2 module as-is](docs/adr/004-scd2-reused-from-terrapath.md)
- [ADR-005: Bronze is Iceberg-native, not queried directly by DuckDB](docs/adr/005-duckdb-cannot-read-local-iceberg-on-windows.md)

## Privacy

**CartMart, and every seller, user, and event here, is entirely fictional.**
This is a from-scratch, intentionally scaled-down build of a clickstream
lakehouse concept from my own project planning, not a copy of any employer's
code, data, or architecture. Every row of data in this repo is generated by
`data_gen/` at setup time.
