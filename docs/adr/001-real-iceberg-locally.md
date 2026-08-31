# ADR-001: Real Apache Iceberg locally, no AWS or Docker required

## Context

A lakehouse pattern is only worth demonstrating if the "lake" part is a real open table format, not a folder of CSVs pretending to be one. But a portfolio demo can't require the reviewer to have an AWS account, run Glue Catalog, or spin up Docker just to see it work.

## Decision

`lakehouse/iceberg_catalog.py` uses pyiceberg's `SqlCatalog`, backed by a local SQLite file, with a local filesystem path as the warehouse location. This is a real Iceberg catalog and a real Iceberg table format: `table.append()`, `table.update_schema()`, and time travel via `table.scan(snapshot_id=...)` are the same calls that would run against production Iceberg on S3. Confirmed by direct spike before any code was written: create a namespace and table, append data, add a column mid-stream, and read an old snapshot, all locally, all working.

The upgrade path to real AWS is a configuration change, not a rewrite: swap `SqlCatalog` for `GlueCatalog`, swap the local `file://` warehouse path for an `s3://` bucket. Every call in `ingest.py` and `transform.py` that touches the catalog stays identical, because pyiceberg's catalog abstraction is designed for exactly this swap.

## Consequences

Nothing in this repo has been run against a real AWS account, so this ADR documents the intended swap, it does not prove it works end to end on Glue and S3. A real engagement would still need to validate IAM permissions, Glue Catalog table registration, and S3 request-cost behavior at scale, none of which a local SQLite catalog can surface. See ADR-005 for a related, more specific limitation: DuckDB cannot query these local Iceberg tables directly on this platform, which shaped how the rest of this project reads bronze data.
