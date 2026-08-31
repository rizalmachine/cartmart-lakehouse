# ADR-003: Watermark-based late-event routing

## Context

Clickstream events do not arrive in event-time order. A mobile client goes offline and flushes a batch of hours-old events once it reconnects. A pipeline that assumes arrival order equals event-time order will silently corrupt any aggregate whose time window it already considered closed, or, if it blindly re-opens every window on every late arrival, never converges to a stable answer at all. This is the core problem streaming systems (Kinesis Data Analytics, Flink, Spark Structured Streaming) solve with watermarks, and the reason this project needed a proxy for one without running any of them.

## Decision

`lakehouse/ingest.py` persists a single watermark (`audit.watermarks`, table-scoped to the `events` stream) across pipeline runs. On each run: any incoming event with `event_ts` before the current watermark is routed to `bronze.late_events` instead of `bronze.events`, a real Iceberg table with the same schema, not a dropped row and not silently merged into an already-reported window. The watermark then advances to `max(event_ts seen this run) - allowed_lateness` (default 30 minutes), never backward (`max(current, new)`), the same monotonicity guarantee a real watermark makes.

`data_gen/generate_events.py` deliberately manufactures late sessions (a configurable fraction of sessions get their `event_ts` shifted hours into the past relative to the rest of the batch), so this path has real material to prove itself against, not just a code path that has never executed. `mart_late_data_summary` (gold) surfaces the late count and percentage per day, the observability half of this story: a real pipeline needs to know how much data missed its window, not just handle it silently.

## Consequences

This is a micro-batch proxy for streaming semantics, not streaming. There is no continuous processing, no per-record latency, and `allowed_lateness` is a single global constant rather than a per-event-type policy. A real system would very likely run this exact watermark logic inside a Kinesis Data Analytics or Flink job instead of a batch script, the watermark concept transfers directly, the execution model does not.
