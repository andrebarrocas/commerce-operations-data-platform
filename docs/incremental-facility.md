# Incremental facility performance

The local incremental publisher maintains `facility_performance` at its existing **facility / UTC-hour** grain. It compares consecutive canonical Silver snapshots, recomputes affected UTC dates and references unchanged immutable Parquet files in a complete release manifest. The six public product contracts and the original lake release remain unchanged.

## Run and inspect

From an activated Python 3.11/3.12 environment installed with `.[dev]`, create a source snapshot and a separate product store:

```sh
commerce demo --orders 100 --directory var/facility-demo
commerce facility-plan --source-manifest var/facility-demo/lake/head.json \
  --store var/facility-product --output var/facility-plan.json
commerce facility-update --source-manifest var/facility-demo/lake/head.json \
  --store var/facility-product --plan var/facility-plan.json
commerce facility-read --manifest var/facility-product/head.json \
  --output var/facility-logical.parquet
```

Planning reads and checks inputs without creating the product store. The saved plan includes the source and parent identities, code/library/contract/reference hashes, changed logical slots, affected dates/hours/shipments and selected-input checksum. Apply rejects a changed source, parent or implementation. Repeating an already applied plan verifies and reuses the same release without publishing files. Saved plan and export commands require new output paths.

After a new `commerce ingest` publication into the **same source lake**, create a new plan and apply it to the **same product store**. Keep the cutoff monotonic. Bounded source backfill heads are rejected: a subset of canonical history cannot replace a complete current product. For historical inspection, pass an older immutable product manifest to `facility-read`; for an intentional source-lineage migration or an earlier cutoff, use a separate store.

Install `.[spark]`, activate that environment, set Java 17's `JAVA_HOME` and use `--engine spark` on both plan and update for actual local PySpark. Driver and worker Python minor versions must match; activating the environment or setting `PYSPARK_PYTHON` explicitly selects the worker interpreter. Changing engines forces a conservative full product rewrite. Spark computes the affected aggregate; the bounded Python coordinator performs contract checks and daily Parquet publication.

## Dependency and time semantics

```mermaid
flowchart LR
  O[Previous pinned canonical Silver] --> P[Compare root event slots]
  N[New pinned canonical Silver] --> P
  P --> I[Old and new event hours plus dispatch dependencies]
  I --> C[Recompute complete affected UTC dates]
  N --> X[Package context outside affected dates]
  X --> C
  C --> Q[Contract and exact population gates]
  R[Verified unchanged daily Parquet] --> M[Complete immutable partition map]
  Q --> M
  M --> H[Atomic independent product head]
  H --> L[Logical reader overlays snapshot updated_at]
```

Corrections replace a `root_event_id` slot. A moved event invalidates its old and new hours, including the old date when its last row disappears. Newly available late events use business time, not their ingestion date. The upstream reconciler decides which correction is knowable at the snapshot cutoff and withholds incomplete histories. This publisher consumes that canonical decision and does not implement a second correction policy.

A package-created correction also invalidates dates containing dispatches that declare that package, from both old and new snapshots. Computing those dates includes all relevant package-created rows, even when their dates are outside the target. Those extra rows provide dispatch latency context and never inflate target-date activity. Facility country/region come from origin reference data. Reference, implementation, library or contract identity changes trigger a full product rewrite.

Physical files contain business columns and omit `updated_at`. The manifest-aware reader materializes that column from the release `as_of` for **every row**, including reused files. This preserves contract 1.0.0 and avoids rewriting otherwise identical business data when only the cutoff advances. A bare Parquet glob is not the logical product; use `read_product(manifest)` or `facility-read`. Original full-snapshot product files continue to contain every logical column.

## Publication and recovery

`contracts/incremental/facility.schema.json` validates plans and releases independently of the public product schema. Releases pin the complete source identity and map UTC dates to immutable files, hashes, row counts, business keys and configured quality results. Readers validate the selected immutable manifest and all listed files; they never discover data by listing staging directories. Empty dates disappear from the new map while older manifests remain readable. An empty product has a typed logical schema.

A single-host process lock serializes planning and publication. New files pass schema/nullability and configured range, reference, uniqueness, timestamp and completeness checks before publication. The union of new and reused keys must exactly match the current canonical source population. Reused files are fully read and checked against size, checksum, keys and date metadata. A pre-publication failure leaves the old head authoritative; rerunning computes a fresh attempt and publishes only when all gates pass. Failed attempt directories remain inspectable and are excluded from readers.

Tests exercise full SQL parity, out-of-order/late history, cross-date corrections and package context, disappearance/reappearance, duplicate source delivery, irrelevant updates, advancing cutoffs, empty input, stale/tampered plans, regressed history, corrupt inputs/files, quality failures, bounded impact and recovery. Actual PySpark tests also cover fractional latency and a non-UTC host timezone. The earlier [process reliability suite](process-reliability.md) tests the original full-lake publisher; it is not evidence of SIGKILL or distributed failure testing for this new publisher.

## Measurement and boundaries

```sh
python scripts/benchmark_incremental_facility.py --days 21 --orders-per-day 100 \
  --trials 3 --work var/incremental-benchmark-new --output var/incremental-results.json
# Optional real Spark experiment; use fresh paths and an active Java/Python environment:
python scripts/benchmark_incremental_facility.py --days 7 --orders-per-day 30 \
  --trials 3 --engine spark --work var/incremental-spark-new \
  --output var/incremental-spark-results.json
```

The harness injects a package time correction and one late order, compares every logical column to the existing independent full SQL builder, checks unchanged file identity, exact replay and pre-publication failure recovery. A smaller warmup is excluded; trial order alternates between a fresh full **facility-only** build and an update of that same product. Source ingestion and the nineteen-output correctness oracle are outside the comparison. Results are not a comparison against the entire platform or an end-to-end streaming benchmark.

Invocation metrics include source rows/bytes/files read, planning and compute time, selected transform rows/serialized JSON bytes, quality time, rewritten rows/Parquet bytes, checked reused bytes and total completion time through head fsync. New publication also reports the actual bytes of the immutable manifest plus head. Stored manifest metrics use `manifest_bytes_written = 0` and a pre-publication completion timer to avoid self-reference; use the **returned invocation metrics** for final totals. Source byte counters cover Silver Parquet, not every contract/code/manifest read. Selected JSON size measures serialization, not physical source I/O. Spark timings exclude a shared session's separately recorded startup.

Current Silver snapshots are single files: change discovery still reads both complete old and new snapshots. Exact replay reads one and verifies all output files. Full target rebuild reads one source snapshot. Complete partition maps include per-row keys, so metadata and integrity costs can outweigh reduced Parquet writes at small scale. Retain both pinned source snapshots and every referenced partition; automatic retention/garbage collection is not implemented.

The source limit is 256 MiB per snapshot, affected-date limit defaults to 31 (explicitly configurable to 366), and collected Spark output is capped at 100,000 facility-hour rows. Source discovery uses driver memory; this is not unbounded CDC, distributed raw-to-Silver processing or an S3 transaction coordinator. It does not refresh downstream rolling feature products. A downstream orchestrator must propagate affected dependencies and publish those consumers separately. No AWS deployment, cost or sustained freshness SLA is inferred from these local checks.
