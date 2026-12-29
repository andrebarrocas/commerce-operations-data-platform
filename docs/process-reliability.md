# Local process crash and concurrency acceptance

Eight scenarios exercise the actual local publisher in separate POSIX Python processes. These extend the existing exception failpoints: the parent sends real **SIGKILL**, verifies exit `-9`, and restarts processing without running the killed child's exception handlers or cleanup code. All data is synthetic, and no AWS resources, credentials, Java or network access are required.

## Crash boundaries

| Kill boundary | Expected visible head | Expected restart |
|---|---|---|
| After Silver writes, before Gold | Previous complete release | Rebuild from retained raw |
| After flushing/fsyncing the candidate head, before `os.replace` | Previous complete release | Rebuild from retained raw |
| Immediately after `os.replace`, before directory fsync | New complete release on the still-running host | Verify/reuse committed artifacts |
| After head directory fsync, before returning an acknowledgement | New complete release | Verify/reuse committed artifacts |

Recovery resubmits only the **old** input batch. The killed writer's new batch, including duplicates and a malformed byte sequence, is recovered from content-addressed raw retention. Expected IDs, source hashes, quarantine/duplicate counts and every logical product value match a separate clean rebuild. All 22 Parquet artifacts are verified. Prior releases remain readable. Incomplete run directories and hidden temporary head files are not published and are retained for deliberate inspection/cleanup.

## Concurrency and readers

- **Distinct batches:** one publisher pauses just before publication. A parent probe verifies its actual OS lock is still held before a second publisher exists. The second publisher observes an actual nonblocking lock failure, waits, and incorporates both retained batches without losing events.
- **Identical input:** competing publishers serialize; the second reuses the committed release and creates no additional attempt directory.
- **Killed lock holder:** SIGKILL interrupts the lock holder after Silver. The waiting process acquires the released OS lock and incorporates the killed writer's retained batch.
- **Reader during publication:** an independent process repeatedly reads one head and checks artifact membership, SHA256, byte/row counts, immutable-manifest equality and the complete logical hash. It also pins the old head before publication and verifies that old release after the new head is visible, then verifies the new release.

Checkpoints are acknowledgements at actual I/O boundaries, not guesses based on sleep durations. Wrappers call the real filesystem operations; the nonblocking lock probe falls back to the original blocking lock call when contended. Fault instrumentation lives under `scripts/reliability/` and does not add fault switches to normal ingestion. Each owned child has bounded waits and is killed/reaped by the harness on failure.

## Run locally

From the repository root, using the documented Python development dependencies:

```sh
python -m pytest -m process -q
make process-test
python scripts/verify_local_reliability.py --trials 3 \
  --work var/process-probe-new --output var/process-results.json
```

The suite uses fresh temporary lakes and complete Bronze/Silver/product/model/feature output. It checks controlled interleavings; it is not an exhaustive proof of every possible schedule or filesystem implementation.

The measurement command refuses existing work/evidence paths, records partial results as failed if a scenario fails, and verifies that the harness and ingestion implementation did not change during measurement. Its scratch directory remains available for inspection. CI runs pytest and the measurement CLI in a dedicated Ubuntu job with only the Python `dev` extra. It retains JSON results, JUnit XML and worker stderr for 14 days; generated lake data is not uploaded. `make check` includes the process tests locally, while the CI jobs split ordinary checks and process acceptance to keep failure ownership clear.

## Observed local run — 2026-12-29

[Machine-readable evidence](../benchmarks/local-process-reliability-2026-12-29.json): all eight scenarios passed in three fresh trials, for 24 completed checks. Each scenario produced the same logical result across trials and matched its clean rebuild. The crash/reader/identical-input cases used 129 unique events; distinct-batch and killed-holder cases used 175. These intentionally small correctness fixtures do not establish scale or a recovery SLO.

| Crash boundary | Median observed recovery | Recovery work |
|---|---:|---|
| After Silver | 0.1168 s | Rebuild all products from retained raw |
| Before head replacement | 0.1145 s | Rebuild all products from retained raw |
| Immediately after head replacement | 0.0018 s | Verify/reuse the committed release |
| After durable commit, before acknowledgement | 0.0019 s | Verify/reuse the committed release |

Recovery time starts when the old batch is resubmitted and ends when the normal publisher returns. It excludes fixture generation, the kill acknowledgement and the independent clean-reference rebuild. Writer completion timings include process startup and deliberately controlled contention. Measurements are from the recorded normal desktop environment, not an isolated load-test host. The JSON includes all raw samples and measurement boundaries; no AWS extrapolation is made.

## Scope limits

SIGKILL on a running host is **not a physical power failure**. The OS and filesystem remain available, so the immediately-after-replace case does not prove durability before directory fsync under power loss. This work does not establish disk-full/torn-write behavior, network-filesystem guarantees, multiple-host publication, S3/Glue transactions, Spark executor-loss recovery, sustained capacity or production recovery SLOs. Those remain explicit separate gates.
