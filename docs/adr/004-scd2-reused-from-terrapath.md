# ADR-004: dim_seller reuses terrapath-migration's SCD2 module as-is

## Context

`dim_seller` needs the exact same true-SCD2 treatment (`dim_farmer`/`dim_plot` got in the sibling terrapath-migration project): sellers get promoted between tiers, the change is only observable at processing time, and downstream facts need to resolve the tier that was actually current when each event happened, not whichever tier is current today.

## Decision

`lakehouse/scd2.py` is the same file as `terrapath-migration/warehouse/scd2.py`, unchanged: `apply_scd2()` for versioning, `resolve_scd2_key()` for the point-in-time join, the same `INCEPTION` epoch for historical backfills versus `as_of` for genuinely-detected changes, the same str-coercion on natural keys before any comparison. `tests/test_scd2.py` in this repo is the same test file for the same reason, the logic has not changed, so the tests that already proved it correct still apply unmodified.

The one new proof point specific to this project: `tests/test_pipeline_e2e.py::test_wave_2_fires_schema_evolution_and_scd2_versioning` exercises the full path end to end, seller tier promotions in wave 2 produce new `dim_seller` versions, and `fct_events` built from wave-1 (pre-promotion) events still resolves to the pre-promotion `seller_key`, proving the point-in-time join holds even when the dimension source (a CSV, see ADR below) and the fact source (Iceberg) are two different systems.

## Consequences

Reusing the file verbatim means a fix to `scd2.py` found in one project does not automatically propagate to the other, they are copies, not a shared package. That is a deliberate tradeoff for two standalone, independently-cloneable portfolio repos rather than one that depends on the other; a real internal platform would factor this into a shared library instead.
