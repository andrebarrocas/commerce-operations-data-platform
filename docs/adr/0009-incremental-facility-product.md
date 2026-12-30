# ADR 0009: Incremental facility aggregates over canonical Silver

Status: accepted and locally implemented, 2026-12-30. See [execution and reproduction](../incremental-facility.md).

## Decision and acceptance boundary

Implement one local incremental Gold product, `facility_performance`, at its existing facility/UTC-hour grain. Read a pinned, committed, unbounded canonical Silver snapshot. Compare logical event slots (`root_event_id`) across consecutive snapshots; corrections replace a slot, and disappearance is a deletion. Recompute complete UTC-day output partitions for affected hours. A changed package's old/new dispatch dependencies can affect other dates. Retain original per-order reconciliation upstream rather than duplicating it here.

Use a separate versioned product release manifest and store so existing full-snapshot readers and the six logical product contracts remain compatible. Publish immutable files, a complete date-to-file map and one atomic local head under a process lock. Reuse unchanged partition paths/checksums; remove an old date from the map if its last row disappears. A supplied dry-run plan is bound to the source, parent, code and reference identities; reject stale plans. Do not mutate the full lake's current head.

The logical `updated_at` remains the snapshot cutoff for every row. Store only business columns in physical Parquet and materialize `updated_at` from release metadata in the manifest-aware reader. Otherwise an advanced cutoff would force every unchanged partition to be rewritten or silently break the existing contract. Bare physical-file reads do not expose the complete logical product.

Provide DuckDB SQL and optional local PySpark computation of the affected aggregate. The local coordinator validates and materializes the bounded aggregate into daily Parquet files; this is not a distributed S3 publisher. Schema/range/reference/uniqueness/completeness rules remain configured by the existing product contract. Reference or transformation changes conservatively rebuild the product.

## Critical review

- Current Silver is one file per snapshot: discovery must read/checksum both old and new snapshots, not claim CDC or source partition pruning.
- Dispatch latency needs package context outside the rewritten dates; include it without counting it in those dates' activity totals.
- Reuse requires integrity checks. Measure their reads separately, together with source discovery, transform input, and new writes; fewer output bytes do not imply lower end-to-end runtime.
- Old source snapshots and reused partition files must remain retained. There is no automatic garbage collector or native table-format time travel.
- Snapshot cutoff changes alone change metadata, not business partitions. Pending/malformed records remain the source lake's responsibility.
- Downstream rolling features are not published by this milestone. Report affected hours/shipments for future dependency propagation; do not claim those features were refreshed.

Accept only with full-rebuild business-value parity, late/corrected/deleted event tests, byte-identical reuse of unaffected partitions, idempotent reruns, stale-plan rejection, publication failure recovery, actual Spark execution, and recorded measurements. This does not implement raw-to-Silver cloud orchestration, multiple-host transactions, or an Iceberg replacement.
