"""Measure one incremental Gold product locally, including discovery and checked reuse."""

from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.metadata
import json
import math
import os
import platform
import statistics
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from commerce_platform.generator import generate_events
from commerce_platform.incremental.model import build_fingerprint
from commerce_platform.incremental.store import read_product, update
from commerce_platform.lake import digest, run
from commerce_platform.products import build_products
from commerce_platform.quality import utc

CUTOFF = datetime(2026, 3, 1, tzinfo=UTC)


def write_events(path: Path, events: list[dict[str, Any]]) -> None:
    path.write_text("".join(json.dumps(e, sort_keys=True) + "\n" for e in events))


def manifest(source: dict[str, Any]) -> Path:
    return Path(source["artifacts"]["silver_events"]["path"]).parent / "manifest.json"


def assert_parity(actual: pa.Table, expected: pa.Table) -> None:
    keys = [("facility_id", "ascending"), ("window_start", "ascending")]
    left, right = actual.sort_by(keys).to_pylist(), expected.sort_by(keys).to_pylist()
    assert actual.schema == expected.schema
    assert len(left) == len(right)
    for a, e in zip(left, right, strict=True):
        for column, value in e.items():
            if isinstance(value, float):
                assert math.isclose(a[column], value, rel_tol=0, abs_tol=1e-9), column
            else:
                assert a[column] == value, column


def measure(source: dict[str, Any], store: Path, engine: str, spark: Any) -> dict[str, Any]:
    began = time.perf_counter()
    result = update(manifest(source), store, engine=engine, spark=spark)
    result["metrics"]["client_wall_seconds"] = time.perf_counter() - began
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=21)
    parser.add_argument("--orders-per-day", type=int, default=100)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--engine", choices=("duckdb", "spark"), default="duckdb")
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 3 <= args.days <= 28 or not 1 <= args.orders_per_day <= 1000 or args.trials < 1:
        parser.error("Use 3..28 days, 1..1000 orders/day and positive trials")
    if args.work.exists() or args.output.exists():
        parser.error("Choose new work and output paths; existing evidence is never overwritten")
    args.work.mkdir(parents=True)
    began = time.perf_counter()
    fingerprint = build_fingerprint(args.engine)
    events = []
    first_day = []
    for day in range(args.days):
        generated = generate_events(
            args.orders_per_day,
            seed=40 + day,
            start=datetime(2026, 1, 1, 23, 35, tzinfo=UTC) + timedelta(days=day),
        )
        events.extend(generated)
        if day == 0:
            first_day = generated
    original = next(e for e in first_day if e["event_type"] == "PACKAGE_CREATED")
    corrected = copy.deepcopy(original)
    corrected.update(
        event_id="benchmark-package-correction",
        entity_version=1
        + max(e["entity_version"] for e in events if e["entity_id"] == original["entity_id"]),
        correction_of_event_id=original["event_id"],
        event_timestamp=(utc(original["event_timestamp"]) - timedelta(minutes=20))
        .isoformat()
        .replace("+00:00", "Z"),
        ingestion_timestamp="2026-02-15T00:00:00Z",
    )
    late = generate_events(
        1,
        seed=900000,
        start=datetime(2026, 1, 2, 8, 0, tzinfo=UTC) + timedelta(days=args.days // 2),
    )
    for event in late:
        event["ingestion_timestamp"] = "2026-02-15T01:00:00Z"
    baseline, delta = args.work / "baseline.jsonl", args.work / "delta.jsonl"
    write_events(baseline, events)
    write_events(delta, [corrected, *late])
    source_start = time.perf_counter()
    old_source = run(baseline, args.work / "lake", as_of=CUTOFF, products=False)
    new_source = run(delta, args.work / "lake", as_of=CUTOFF, products=False)
    source_setup_seconds = time.perf_counter() - source_start
    # Existing full SQL and all its models are a correctness oracle, never timed
    # as a competing target-only implementation.
    canonical = pq.read_table(new_source["artifacts"]["silver_events"]["path"]).to_pylist()
    for row in canonical:
        row["payload"] = json.loads(row["payload_json"])
    oracle = build_products(canonical, args.work / "oracle", CUTOFF)
    expected = pq.read_table(oracle["facility_performance"]["path"])

    spark = None
    startup_seconds = None
    if args.engine == "spark":
        from pyspark.sql import SparkSession

        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        startup = time.perf_counter()
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("incremental-facility-benchmark")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        startup_seconds = time.perf_counter() - startup
    try:
        warm_path = args.work / "warmup.jsonl"
        write_events(warm_path, first_day)
        warm_source = run(warm_path, args.work / "warmup-lake", as_of=CUTOFF, products=False)
        update(manifest(warm_source), args.work / "warmup-product", engine=args.engine, spark=spark)
        trials = []
        for trial in range(args.trials):
            store = args.work / f"incremental-{trial}"
            first = update(manifest(old_source), store, engine=args.engine, spark=spark)
            order = ("incremental", "full") if trial % 2 == 0 else ("full", "incremental")
            observed = {}
            for mode in order:
                selected_store = store if mode == "incremental" else args.work / f"full-{trial}"
                observed[mode] = measure(new_source, selected_store, args.engine, spark)
                assert_parity(read_product(selected_store / "head.json"), expected)
            incremental = observed["incremental"]
            old_parts, new_parts = (
                first["release"]["partitions"],
                incremental["release"]["partitions"],
            )
            affected = set(incremental["plan"]["affected_dates"])
            reused = set(old_parts) - affected
            assert reused, "Fixture must leave unchanged partitions to verify"
            assert all(new_parts[day] == old_parts[day] for day in reused)
            replay = measure(new_source, store, args.engine, spark)
            assert replay["reused"]
            assert replay["metrics"]["parquet_bytes_written"] == 0
            assert replay["metrics"]["manifest_bytes_written"] == 0
            assert_parity(read_product(store / "head.json"), expected)
            trials.append(
                {
                    "trial": trial + 1,
                    "execution_order": list(order),
                    "affected_dates": sorted(affected),
                    "affected_hours": len(incremental["plan"]["affected_hours"]),
                    "changed_event_slots": incremental["plan"]["changed_event_slots"],
                    "full": observed["full"]["metrics"],
                    "incremental": incremental["metrics"],
                    "replay": replay["metrics"],
                    "business_parity": "pass",
                    "unchanged_partition_identity": "pass",
                }
            )
        recovery_store = args.work / "recovery"
        update(manifest(old_source), recovery_store, engine=args.engine, spark=spark)
        before = (recovery_store / "head.json").read_bytes()
        try:
            update(
                manifest(new_source),
                recovery_store,
                engine=args.engine,
                spark=spark,
                failpoint="before_publish",
            )
        except RuntimeError as error:
            assert "Injected failure" in str(error)
        else:
            raise AssertionError("Fault injection did not fire")
        assert (recovery_store / "head.json").read_bytes() == before
        recovered = measure(new_source, recovery_store, args.engine, spark)
        assert_parity(read_product(recovery_store / "head.json"), expected)
        assert build_fingerprint(args.engine) == fingerprint, "Code changed during measurement"
        medians = {
            mode: {key: statistics.median(t[mode][key] for t in trials) for key in trials[0][mode]}
            for mode in ("full", "incremental", "replay")
        }
        packages = ["duckdb", "pyarrow", "jsonschema"]
        if spark:
            packages.append("pyspark")
        report = {
            "scope": "single-host target-only Gold publication over prebuilt canonical Silver; no AWS",
            "measurement_boundary": "client includes discovery, checksums, compute, quality, Parquet, manifests and fsync; source ingestion and oracle excluded",
            "limitations": [
                "full reads one Silver snapshot; incremental reads both snapshots; replay reads one",
                "source byte counters exclude manifest/contract/code reads; JSON transform bytes are serialization size, not partition-pruned physical I/O",
                "reused Parquet files are fully read for integrity; manifest maps include keys for every output row",
                "normal desktop environment, warm filesystem caches, no isolated host or scale claim",
                "Spark shares one local[2] session; startup is separate and writes use the bounded Python coordinator",
                "recovery is a caught pre-publication exception, not process/worker/host loss",
                "median values summarize trials; one-trial output is smoke evidence only",
            ],
            "command": f"python scripts/benchmark_incremental_facility.py --days {args.days} --orders-per-day {args.orders_per_day} --trials {args.trials} --engine {args.engine} --work <new-dir> --output <new-result.json>",
            "environment": {
                "os": platform.platform(),
                "machine": platform.machine(),
                "logical_cpus": os.cpu_count(),
                "python": platform.python_version(),
                "packages": {p: importlib.metadata.version(p) for p in packages},
                "spark_master": "local[2]" if spark else None,
                "java_version": spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
                if spark
                else None,
            },
            "build_fingerprint": fingerprint,
            "harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "days_generated": args.days,
            "orders_initial": args.days * args.orders_per_day,
            "orders_late": 1,
            "events_initial": len(events),
            "delta_events": 1 + len(late),
            "canonical_events_latest": len(canonical),
            "baseline_sha256": hashlib.sha256(baseline.read_bytes()).hexdigest(),
            "delta_sha256": hashlib.sha256(delta.read_bytes()).hexdigest(),
            "source_silver_sha256": new_source["artifacts"]["silver_events"]["sha256"],
            "source_silver_bytes": new_source["artifacts"]["silver_events"]["bytes"],
            "output_rows": len(expected),
            "oracle_logical_sha256": digest(expected.to_pylist()),
            "source_setup_seconds_excluded": source_setup_seconds,
            "spark_session_startup_seconds_excluded": startup_seconds,
            "warmup": "one initial day, one untimed product publication before trials",
            "trials": trials,
            "medians": medians,
            "failure_recovery": {
                "parity": "pass",
                "previous_head_preserved": True,
                **recovered["metrics"],
            },
            "harness_total_seconds": time.perf_counter() - began,
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")
        print(json.dumps({"engine": args.engine, "output_rows": len(expected), "medians": medians}))
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
