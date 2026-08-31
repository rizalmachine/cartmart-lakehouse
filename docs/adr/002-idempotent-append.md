# ADR-002: Idempotent append by dedupe-before-write, plus a content hash

## Context

A real webhook or mobile-client event stream retries on timeout. The same event can arrive twice with the same `event_id`, or, worse, arrive twice with the same `event_id` but a corrupted or partially-different payload the second time, a bug class a naive dedupe-on-insert would hide rather than catch.

## Decision

`lakehouse/ingest.py`'s `append_events()` reads the `event_id`s already present across bronze (see ADR-005 on why that read has to check both `bronze.events` and `bronze.late_events`, not just the table being written to right now), filters the incoming batch down to genuinely new rows, and only then appends. Replaying the exact same batch any number of times is a no-op: `tests/test_ingest.py::test_replaying_the_same_batch_is_a_true_noop` proves it across three consecutive runs.

Every row also gets an `event_hash`, a SHA256 of its own field values, computed at ingest time if not already present. This does not currently gate the write (a same-id-different-hash row is still accepted, since resolving that conflict is a business decision, not a plumbing one), but it is stored specifically so that a future data-quality check can ask "did any event_id ever appear with more than one hash" without needing to have decided that policy up front.

## Consequences

Dedup here is exact-match on `event_id`. It does not attempt semantic dedup (the same real-world action reported under two different generated IDs), which is a real failure mode in production event systems but out of scope for what this project is demonstrating.
