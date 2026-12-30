# Measurement protocol

Numbers belong here only after execution. No production usage, AWS latency or performance improvement is inferred from laptop experiments.

## Local protocol

Use a fixed seed, start time, order count and fault rates. Record exact command, input SHA-256, logical output hash, package versions, CPU/OS, wall and process CPU duration, peak resident memory (with platform-specific units), bytes and record counts. Report generation and processing throughput separately. Exclude a correctness smoke test from performance claims. Run warmup and repeated trials for comparative results; a single run is a smoke measurement, not a stable capacity estimate.

Measure baseline, exact replay, a pre-publication injected failure followed by recovery, and data-quality duration. Event-time delay in a synthetic fixture is an input property, not real end-to-end latency. Spark runtime must come from an actual JVM job; DuckDB runtime is never labelled Spark.

## Redshift protocol

Cloud results were initially unmeasured; the supervised 2026-11-08 experiment is recorded below. Load identical seeded inputs into AUTO, EVEN and KEY variants, collect EXPLAIN and query IDs, disable result caching per session, randomize query/variant order, execute warmups and multiple measured runs, and save medians/tails with row counts and system metadata. Keep joins, date predicates, windows and aggregations fixed across variants. Record redistribution, skew, compression and scan behavior only from observed plans/system views. Materialized view refresh cost must accompany query benefit. Redshift does not enforce primary/foreign key integrity; run explicit data tests before query optimization can rely on constraints.

Client elapsed time includes API/network/polling and must be labelled. Engine query duration requires system query-history evidence. Do not manufacture a latency when credentials or a warehouse are unavailable.

## Observed local results — 2026-10-04

Evidence: [full local measurement JSON](benchmarks/local-5000-orders.json). Apple M4, 24 GiB RAM, 10 logical CPUs, macOS 26.6.2, Python 3.11.14, DuckDB 1.5.6, PyArrow 23.0.1. Three measured complete rebuilds followed a smaller 40-order warmup. Normal desktop environment; no isolated-host or capacity claim.

| Measurement | Observed result | Boundary |
|---|---:|---|
| Workload | 5,000 orders / 71,568 unique events | Fixed seed 42, independently generated |
| Input attempts | 72,563 | Includes 709 exact duplicates and 286 malformed records |
| Late events | 2,194 | Simulated observation delay >48h, not measured cloud latency |
| Input bytes | 49,386,964 | Actual JSONL size |
| Median processing time | 29.188 s | Raw read, validation, reconciliation, products and quality; head sync follows |
| Median client completion time | 29.366 s | Full call including durable publication |
| Median throughput | 2486.1 attempts/s | Input attempts, not just accepted events |
| Median unique-event throughput | 2452.0 events/s | Unique accepted population |
| Median quality execution | 4.831 s | Contract-driven product checks, including reads of output artifacts |
| Exact replay | 0.091 s | Source + committed artifact checksum validation, no transformations |
| Failure recovery | 29.410 s | Full rerun after injected pre-commit failure to identical logical output |
| Peak process RSS | 1.527 GiB | Maximum across all trials/warmup/recovery, not a per-stage claim |
| Published Parquet bytes | 14,082,962 | 22 artifacts; no cloud-dollar conversion |

All three rebuilds and recovery produced the same logical result hash. The earlier development attempt was invalidated by code changes during its replay check and is not included as performance evidence. Source completeness was 100% against the generator's independently recorded valid-event IDs; this does not establish a production SLA or make malformed source noise disappear.

## Observed Spark result — 2026-10-04

[Recorded Spark result](benchmarks/spark-71568-events.json): PySpark 3.5.7, Java 17.0.20.1, `local[2]`, 71,568 canonical Silver events (4,760,355 bytes). The measured Spark job took **8.643 seconds**, with **10.824 seconds** of client wall time including JVM startup. It wrote 9,999 order-line facts, 5,500 shipment summaries and 228 facility-hour rows. This is one local run.

The Python and Spark measurements cover different workloads: Python includes raw validation, semantic reconciliation and nineteen product/model outputs, while Spark starts from canonical Silver and builds three projections. These timings do not establish a comparative speedup or EMR runtime. Separate cloud observations follow; a final reconciled AWS dollar invoice remains unavailable.

To reproduce the Spark experiment after producing a committed local snapshot:

```bash
python scripts/benchmark_spark.py --manifest var/lake/head.json \
  --output var/spark-benchmark-new --result benchmarks/my-spark-run.json
```

## Observed AWS acceptance — 2026-11-08

[Cloud evidence and measurement boundaries](docs/aws-verification.md): 1,000 orders produced 14,307 unique events. Kinesis/Firehose retained all 14,321 attempts, including ten duplicates and four malformed payloads. Control reconciliation took 157.990 seconds from experiment start; this is not per-event transport latency. An actual denied-write/retry-exhaustion drill retained the failed batch in 26.969 seconds and recovered in 9.025 seconds after replay.

EMR 7.12.0 / Spark 3.5.6-amzn-1 processed the captured Silver snapshot in 17.225 driver-measured transformation seconds, with 70 AWS execution seconds and 126.866 submission-to-terminal seconds. All three projections matched the local SQL products. The initial permission failure is retained alongside successful retry evidence.

Redshift correctness passed for 1,099 shipments. AUTO, EVEN and KEY benchmark variants each used one warmup and three measured trials over carrier aggregates, order joins and time predicates; results matched. [Observed medians and samples](benchmarks/aws-2026-11-08/redshift-benchmark.json) and [actual plans/query receipts](benchmarks/aws-2026-11-08/redshift-statements.json) are retained. This small population tests the harness, not production-scale tuning; no speedup or preferred layout is claimed.

## Observed process reliability — 2026-12-29

[Recorded process results](benchmarks/local-process-reliability-2026-12-29.json) cover three trials of eight actual subprocess scenarios: four SIGKILL boundaries, distinct/identical concurrent publishers, a killed lock holder and a reader spanning publication. All 24 checks passed and matched clean rebuilds across all 22 artifacts. The fixtures use 129 or 175 unique events and explicitly include duplicate and malformed input.

Median recovery was 0.1168 s after Silver and 0.1145 s before head replacement, including full product rebuilds from retained raw. After replacement/commit, checksum-verified reuse took medians of 0.0018/0.0019 s. These are measured correctness-fixture timings, not production RTOs, capacity figures or comparisons with the larger October workloads. Python 3.11.14, macOS 27.3.1/arm64, DuckDB 1.5.6 and PyArrow 23.0.1 are recorded with the implementation/harness hashes. See [the detailed protocol and exclusions](docs/process-reliability.md).

## Incremental facility publication — 2026-12-30

The [target-only measurement harness](scripts/benchmark_incremental_facility.py) compares a fresh full `facility_performance` publication with an incremental update of that same product. It includes planning, source discovery, reused-file integrity, compute, quality, daily Parquet, complete manifests and head fsync. Upstream raw-to-Silver ingestion and the independent nineteen-output SQL correctness oracle are excluded. One package correction crosses midnight; one coherent late order changes another date. All logical columns match the oracle (floating measures use absolute tolerance 1e-9); unchanged file descriptors remain identical, replay writes nothing, and injected pre-publication recovery preserves the previous head and restores parity.

[DuckDB evidence](benchmarks/local-incremental-facility-2026-12-30.json): 2,100 initial orders over 21 generated days, 29,971 latest canonical events, 523 facility-hour output rows and 22 daily partitions. Three trials follow a smaller warmup and alternate comparison order. macOS 27.3.1/arm64, Python 3.11.14, DuckDB 1.5.6 and PyArrow 23.0.1; a normal desktop with warm filesystem caches, not an isolated capacity experiment.

| Median or fixed count per trial | Fresh full facility product | Incremental update |
|---|---:|---:|
| Silver rows read for discovery | 29,971 | 59,938 (old + new) |
| Silver Parquet bytes read | 2,079,808 | 4,158,581 |
| Selected transform rows, including package context | 10,649 | 1,113 |
| Daily partitions written / reused | 22 / 0 | 3 / 19 |
| New Parquet bytes | 90,369 | 12,016 |
| Reused Parquet bytes verified | 0 | 78,353 |
| Complete manifest + head bytes written | 123,034 | 123,502 |
| Compute time | 0.0468 s | 0.0227 s |
| Quality time | 0.0892 s | 0.0102 s |
| Client completion | 1.0480 s | 0.9261 s |

The independent recovery call took 0.9312 s; median exact replay took 0.5014 s while reading one source snapshot and verifying all 22 output files. These fixture timings are not operational RTOs or established performance improvements. Full discovery and growing metadata remain material costs; fewer Parquet writes do not imply partition-pruned source reads or lower AWS charges.

[Actual PySpark evidence](benchmarks/spark-incremental-facility-2026-12-30.json) uses a separate smaller workload: 210 initial orders over seven days, 2,993 latest canonical events, 151 facility-hour rows and eight output dates. PySpark 3.5.7 / Java 17.0.20.1 ran three measured trials in one `local[2]` session after warmup; session startup of 1.6656 s is recorded separately. Full/incremental median compute was 0.5190/0.5423 s and client completion was 0.6684/0.6814 s. The update wrote three dates (11,747 Parquet bytes) and reused five; the full build wrote eight (31,783 bytes). The smaller input did **not** make this incremental Spark run faster. Its timings are not comparable to the larger DuckDB workload or to EMR. Parquet materialization uses the bounded local Python publisher after Spark aggregation.

Run the commands in [the incremental guide](docs/incremental-facility.md) with fresh work/result paths. CI also runs a three-day, four-orders/day, one-trial correctness smoke and retains its JSON; that smoke is not comparative performance evidence. No AWS resources were created or contacted for these experiments.
