# Production-Grade Commerce Operations Data Platform

This platform reconstructs the history of orders, inventory reservations, packages and shipments from versioned events. It is designed to answer operational questions about fulfillment progress, delivery reliability and inventory allocation while making data quality, lineage and replay behavior inspectable.

Independent data engineering portfolio for fictional **Meridian Commerce**. All records, business rules, schemas and designs are synthetic. There is no employer affiliation, production usage, proprietary architecture or claimed performance improvement.

The working local platform turns versioned commerce events into immutable Parquet snapshots, six reusable data products, dimensional models and point-in-time feature datasets. It preserves malformed inputs, reconciles late history, detects identity conflicts, applies explicit corrections, and publishes through a single atomic manifest. A temporary AWS deployment has passed Kinesis/Firehose delivery, Lambda quarantine/recovery, EMR projection parity and Redshift transactional load tests; see [cloud verification](docs/aws-verification.md). Raw-to-Silver reconciliation uses a supervised local bridge; unattended cloud orchestration and transactional S3/Glue publication remain unimplemented.

## Run locally

Python 3.11 or 3.12; Linux or macOS. The baseline needs no AWS credentials, Docker or Java. Work from this repository directory because contract and SQL artifacts are intentionally part of the source checkout.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -c requirements.lock -e '.[dev,aws]'
make check
commerce demo --orders 1000 --directory var/demo
```

The demo generates coherent orders, line items, reservations, packages, shipments, delivery attempts, cancellations and returns. It includes out-of-order and >48-hour-late arrivals, duplicate deliveries and malformed input. `var/demo/lake/head.json` identifies the committed release, its checksums, quality results and measured timings. Read artifacts from that manifest; globbing all runs would include failed attempts and old releases.

```bash
commerce generate --orders 5000 --seed 42 --faults --output var/events.jsonl
commerce ingest --input var/events.jsonl --lake var/lake \
  --as-of 2026-02-01T00:00:00Z --control var/events.control.json
# Repeating the same command verifies committed checksums and reuses the release.
commerce backfill --input var/events.jsonl --lake var/lake \
  --as-of 2026-02-01T00:00:00Z --start 2026-01-01 --end 2026-01-03
```

Backfill bounds are half-open UTC dates, limited to 31 days. They filter the three windowed operational products into a separate backfill head; complete entity snapshots, facts and features retain full-history context. A backfill cannot replace the global head. This is an explicit, bounded portfolio implementation, not a general incremental backfill orchestrator.

## What is implemented

| Increment | Working behavior | Verification |
|---|---|---|
| Phase 0 | Requirements, domain, contracts, seven ADRs and critical review | 24 examples across 12 types/two versions, negative cases, schema and semantic contract checks |
| Foundation | Seeded Python generator, static references, strict validation, configurable quality | Unit, contract, calendar, compatibility and business-rule tests |
| Local lake | Raw preservation; Bronze/Silver/Gold Parquet; correction history; quarantine; atomic commit | Replay/backfill checks plus real SIGKILL, competing writers and readers verifying complete releases |
| Products | Six exact product schemas; facts/dimensions; three feature outputs | Executed SQL, grain, quantity, FK, temporal availability and deterministic result tests |
| Incremental Gold | Affected-date planning and independent `facility_performance` releases with immutable partition reuse | Full SQL parity, late/corrected history, replay, quality failures, recovery and actual PySpark |
| Spark | Actual PySpark projections of canonical Silver, joins, windows, partitioned writes | JVM integration and actual EMR job; all projection business columns match local SQL |
| AWS integration | Kinesis producer, Lambda quarantine signals, Firehose capture bridge, Terraform | Real delivery, duplicates, malformed bytes, denied writes, retry exhaustion and replay |
| Warehouse | Redshift COPY, atomic MERGE/ledger, tombstones, session-local staging | Real rollback/replay/concurrency tests; small AUTO/EVEN/KEY and materialized-view experiment |
| Operations | CLI, benchmark harnesses, runbooks, bounded metrics and CI | Real local/cloud measurements, CloudWatch failure alarm observed; final billing pending |

The product surface comprises `order_fulfillment`, `shipment_lifecycle`, `facility_performance`, `carrier_performance`, `delivery_reliability`, and `inventory_movements`. Each has a machine-readable owner role, schema, grain, quality rules, SLA targets, lineage, usage restrictions and cost metadata. Source completeness, transformation coverage and rejected-record reconciliation are separate measures. Targets are not achieved SLAs.

[Incremental facility processing](docs/incremental-facility.md) compares canonical Silver snapshots, recomputes affected UTC dates and reuses verified unchanged daily Parquet files. Package corrections propagate into dependent dispatch dates. A separate manifest-aware reader preserves the existing logical schema, including the snapshot cutoff on reused rows. Discovery still scans complete Silver snapshots; the benchmark measures that cost alongside output reuse. This path is local and requires no AWS credentials.

The complete local suite passed 149 tests, including actual PySpark. In the [recorded local workload](benchmarks/local-incremental-facility-2026-12-30.json), an update over 29,971 canonical events rewrote three daily partitions and reused nineteen, with full SQL parity. [Measurement notes](benchmarks.md) include discovery and metadata costs plus a separate Spark experiment; reduced writes are not a claim of general speedup.

```sh
commerce facility-plan --source-manifest var/demo/lake/head.json \
  --store var/facility --output var/facility-plan.json
commerce facility-update --source-manifest var/demo/lake/head.json \
  --store var/facility --plan var/facility-plan.json
commerce facility-read --manifest var/facility/head.json --output var/facility.parquet
```

[Process reliability acceptance](docs/process-reliability.md) exercises four abrupt-crash boundaries, distinct/identical concurrent publishers, a killed lock holder and a reader pinned to the previous release. These are real local subprocess tests over all 22 artifacts; they need no AWS deployment and do not claim physical power-loss or distributed transaction guarantees.

```sh
make process-test
python scripts/verify_local_reliability.py --trials 3 \
  --work var/process-probe-new --output var/process-results.json
```

Use fresh paths: the measurement command refuses to overwrite existing work or evidence. [Recorded local results](benchmarks/local-process-reliability-2026-12-29.json) contain three trials per scenario, actual recovery times and environment/harness hashes. CI runs a separate process-reliability job and retains its JSON results, JUnit report and bounded diagnostics as an artifact. `make check` includes the process tests; Java/Spark remains an explicit additional gate.

## Spark

Install Java 17 and set `JAVA_HOME`, then:

```bash
pip install -c requirements.lock -e '.[spark]'
make spark-test
python spark/curate.py --input /absolute/path/from/manifest/silver_events.parquet \
  --output var/spark-attempt-1 --metrics var/spark-attempt-1.json --master 'local[2]'
```

This job performs real Spark processing over a canonical Silver artifact and writes new serving projections. It does not independently implement the Python validation/reconciliation pipeline or publish an AWS catalog transaction. Local Spark 3.5.7 and EMR's Spark 3.5.6-amzn-1 were both exercised; business-column parity passed for the acceptance workload.

## Evidence, design and operations

Start with [requirements](requirements.md), [architecture](architecture.md), [domain model](domain-model.md), [data contracts](data-contracts.md), [Phase 0 review](docs/phase-0-review.md), [ADRs](docs/adr/README.md) and [roadmap](roadmap.md). For the executed gates, see [verification](docs/verification.md). For operation, see [reliability](reliability.md), [measurements](benchmarks.md), [cost](cost.md), [warehouse](docs/warehouse.md) and [AWS deployment](docs/aws-deployment.md).

```bash
python scripts/benchmark_local.py --orders 5000 --trials 3 \
  --work var/benchmark-new --output benchmarks/my-local-run.json
```

Use a new work directory. Results record input hashes, scale, software/hardware, generation and processing throughput, measured quality time, replay/recovery durations and process peak memory. Fixture ingestion timestamps model late arrival; they are not observed network latency. Redshift scripts capture actual results only when explicitly connected to a configured warehouse.

## Boundaries that matter

* Local publication uses a process lock and filesystem rename on one host. S3 needs a separate cloud commit coordinator; concurrent cloud publication is not implemented.
* Local processing scans retained history and materializes a bounded snapshot in memory. It is deliberately easy to audit and is not claimed to handle unlimited retention.
* Plain Parquet avoids an unnecessary table-format dependency for the single-writer snapshot scope. Iceberg adoption criteria—concurrent writes, row-level mutations, transaction/time-travel needs and rewrite costs—are documented in an ADR.
* Late incomplete history is withheld and listed in semantic quarantine; contradictory evidence fails publication. Correcting an ID conflict requires an audited source disposition, which remains a manual incident action.
* Warehouse serving, cloud IAM behavior, fault recovery, cost and SLA compliance need real deployment evidence. No Rust producer or ML model is included; neither would compensate for missing core reliability.

CI runs Python tests, lint, typing, contracts, SQL/data assertions, a real Spark test and Terraform/OpenTofu validation. Deployment remains a deliberate, separately configured action with persistent remote state and an explicit budget.
