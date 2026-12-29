#!/usr/bin/env python3
"""Measure actual POSIX crash/recovery scenarios using only synthetic local files."""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path

from reliability.scenarios import (
    CRASH_STAGES,
    concurrent_writers,
    crash_recovery,
    readers_during_publication,
)

from commerce_platform.lake import _fingerprint

ROOT = Path(__file__).resolve().parents[1]


def harness_hash() -> str:
    files = [
        Path(__file__),
        *sorted((ROOT / "scripts/reliability").glob("*.py")),
        ROOT / "tests/test_process_reliability.py",
    ]
    return hashlib.sha256(
        json.dumps(
            [
                (str(path.relative_to(ROOT)), hashlib.sha256(path.read_bytes()).hexdigest())
                for path in files
            ]
        ).encode()
    ).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--work",
        type=Path,
        required=True,
        help="New synthetic scratch directory; existing paths are refused",
    )
    parser.add_argument("--output", type=Path, required=True, help="New JSON evidence file")
    parser.add_argument("--trials", type=int, choices=range(1, 11), default=3)
    args = parser.parse_args()
    if os.name != "posix" or not __debug__:
        parser.error("Use POSIX Python without -O; this harness tests flock, rename and SIGKILL")
    if args.work.exists() or args.output.exists():
        parser.error(
            "Choose a new work directory and evidence file; existing data is never replaced"
        )
    args.work.mkdir(parents=True)
    report = {
        "state": "running",
        "observed_at": datetime.now(UTC).isoformat(),
        "scope": "Controlled single-host POSIX process failures on synthetic local files; not power loss, disk failure, S3 transactions, Spark worker loss or an SLO",
        "aws_resources_created": 0,
        "trials_per_scenario": args.trials,
        "implementation_hash": _fingerprint(),
        "harness_sha256": harness_hash(),
        "environment": {
            "os": platform.platform(),
            "machine": platform.machine(),
            "python": platform.python_version(),
            "logical_cpus": os.cpu_count(),
            "packages": {
                name: importlib.metadata.version(name)
                for name in ("pyarrow", "duckdb", "jsonschema")
            },
        },
        "measurement_boundaries": {
            "recovery_seconds": "From resubmitting the old batch to run() returning; new batch is recovered from retained raw; excludes clean-reference rebuild",
            "termination_ack_seconds": "SIGKILL request through wait() observing exit -9",
            "completion_seconds": "Writer process startup, controlled lock contention and completion; excludes fixture baseline and reference rebuild",
        },
        "results": [],
    }
    began = time.monotonic()
    try:
        for trial in range(1, args.trials + 1):
            for stage in CRASH_STAGES:
                result = crash_recovery(args.work / f"trial-{trial}-{stage}", stage)
                report["results"].append({"trial": trial, **result})
            for name, options in (
                ("distinct", {}),
                ("identical", {"same_input": True}),
                ("killed-owner", {"kill_owner": True}),
            ):
                result = concurrent_writers(args.work / f"trial-{trial}-{name}", **options)
                report["results"].append({"trial": trial, **result})
            result = readers_during_publication(args.work / f"trial-{trial}-reader")
            report["results"].append({"trial": trial, **result})
        summaries = {}
        for name in sorted({r["scenario"] for r in report["results"]}):
            results = [r for r in report["results"] if r["scenario"] == name]
            assert len({r["logical_hash"] for r in results}) == 1, "Results changed across trials"
            summary = {"trials": len(results), "identical_logical_results": True}
            for metric in ("recovery_seconds", "completion_seconds"):
                values = [r[metric] for r in results if metric in r]
                if values:
                    summary[f"median_{metric}"] = statistics.median(values)
            summaries[name] = summary
        assert harness_hash() == report["harness_sha256"], "Harness changed during measurement"
        assert _fingerprint() == report["implementation_hash"], (
            "Implementation changed during measurement"
        )
        report.update(state="pass", summaries=summaries)
    except BaseException as error:
        report.update(state="fail", error_type=type(error).__name__)
        raise
    finally:
        report["elapsed_seconds_including_fixtures_and_reference_rebuilds"] = (
            time.monotonic() - began
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(
        json.dumps(
            {
                "state": report["state"],
                "scenarios": 8,
                "trials": args.trials,
                "completed_checks": len(report["results"]),
                "output": str(args.output),
            }
        )
    )


if __name__ == "__main__":
    main()
