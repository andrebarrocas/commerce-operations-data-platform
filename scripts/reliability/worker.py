"""Fresh-process workers. Fault instrumentation exists only in this test harness.

The original I/O calls still execute. A checkpoint acknowledgement is emitted
only at the actual lock/write/replace boundary, and the parent decides when to
continue or deliver SIGKILL. No runtime environment variables activate faults.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import select
import sys
import traceback
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from commerce_platform import lake
from commerce_platform.products import EXTRA_TABLES, PUBLIC_PRODUCTS
from commerce_platform.quality import utc

ARTIFACTS = {"bronze", "silver_history", "silver_events", *PUBLIC_PRODUCTS, *EXTRA_TABLES}


def emit(event: str, **fields: Any) -> None:
    print(json.dumps({"event": event, **fields}), flush=True)


def receive() -> str:
    command = sys.stdin.readline()
    if not command:
        raise RuntimeError("Parent control pipe closed")
    return command.strip()


def verify_snapshot(root: Path, manifest: dict[str, Any]) -> None:
    """Read only paths from one pinned manifest; verify every artifact's contents."""
    artifacts = manifest["artifacts"]
    if set(artifacts) != ARTIFACTS:
        raise AssertionError("Reader observed an incomplete artifact set")
    attempt = Path(artifacts["bronze"]["path"]).parent
    if not attempt.is_relative_to(root.resolve() / "runs"):
        raise AssertionError("Manifest artifact is outside the selected test lake")
    if json.loads((attempt / "manifest.json").read_text()) != manifest:
        raise AssertionError("Head and immutable manifest differ")
    logical = {}
    for name, artifact in artifacts.items():
        path = Path(artifact["path"])
        if not path.is_relative_to(attempt):
            raise AssertionError("Manifest mixes artifacts from different runs")
        content = path.read_bytes()
        if hashlib.sha256(content).hexdigest() != artifact["sha256"]:
            raise AssertionError(f"Reader observed corrupt/partial artifact: {name}")
        if len(content) != artifact["bytes"]:
            raise AssertionError(f"Reader observed an incorrect artifact size: {name}")
        table = pq.read_table(pa.BufferReader(content))
        if table.num_rows != artifact["row_count"]:
            raise AssertionError(f"Reader observed an incorrect row count: {name}")
        if name != "bronze":
            logical[name] = table.to_pylist()
    if lake.digest(logical) != manifest["logical_hash"]:
        raise AssertionError("Reader observed a mixed or incorrect logical release")


def writer(config: dict[str, Any]) -> None:
    root = Path(config["lake"])
    head = root / "head.json"
    pauses = set(config.get("pauses", []))
    original_flock, original_replace = fcntl.flock, os.replace
    original_parquet, original_atomic = lake._parquet_events, lake.atomic_json

    def checkpoint(stage: str) -> None:
        if stage in pauses:
            emit("checkpoint", stage=stage)
            if receive() != "continue":
                raise RuntimeError("Unexpected checkpoint command")

    def flock(descriptor: int, operation: int) -> None:
        if operation != fcntl.LOCK_EX:
            original_flock(descriptor, operation)
            return
        # Prove actual OS contention without guessing from time.sleep. On a
        # contended acquisition, then use the runtime's original blocking call.
        try:
            original_flock(descriptor, operation | fcntl.LOCK_NB)
        except BlockingIOError:
            emit("lock_contended")
            original_flock(descriptor, operation)
        checkpoint("lock_acquired")

    def parquet(path: Path, events: list[dict[str, Any]]) -> None:
        original_parquet(path, events)
        if path.name == "silver_events.parquet":
            checkpoint("after_silver")

    def replace(source: Any, target: Any) -> None:
        if Path(target) == head:
            checkpoint("before_head_replace")
        original_replace(source, target)
        if Path(target) == head:
            checkpoint("after_head_replace")

    def atomic(path: Path, value: Any) -> None:
        original_atomic(path, value)
        if path == head:
            checkpoint("after_commit")

    with (
        patch.object(fcntl, "flock", flock),
        patch.object(os, "replace", replace),
        patch.object(lake, "_parquet_events", parquet),
        patch.object(lake, "atomic_json", atomic),
    ):
        report = lake.run(
            Path(config["input"]),
            root,
            as_of=utc(config["as_of"]),
            expected_ids=set(config["expected_ids"]),
        )
    Path(config["result"]).write_text(json.dumps(report))
    emit("finished")


def reader(config: dict[str, Any]) -> None:
    root = Path(config["lake"])
    seen: list[str] = []
    checks = pinned_checks = 0
    while True:
        manifest = json.loads((root / "head.json").read_text())
        verify_snapshot(root, manifest)
        checks += 1
        if manifest["run_key"] not in seen:
            seen.append(manifest["run_key"])
            emit("snapshot", run_key=manifest["run_key"])
        if not select.select([sys.stdin], [], [], 0.01)[0]:
            continue
        command = receive()
        if command == "pin":
            pinned = json.loads((root / "head.json").read_text())
            emit("pinned", run_key=pinned["run_key"])
            if receive() != "continue":
                raise RuntimeError("Unexpected pinned-reader command")
            verify_snapshot(root, pinned)
            pinned_checks += 1
            emit("pinned_verified", run_key=pinned["run_key"])
        elif command == "stop":
            Path(config["result"]).write_text(
                json.dumps(
                    {
                        "verified_snapshots": checks,
                        "observed_run_keys": seen,
                        "pinned_snapshots_verified_after_publication": pinned_checks,
                    }
                )
            )
            emit("finished")
            return
        else:
            raise RuntimeError("Unexpected reader command")


def main() -> None:
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    config = json.loads(Path(sys.argv[1]).read_text())
    try:
        {"writer": writer, "reader": reader}[config["role"]](config)
    except BaseException as error:
        emit("error", error_type=type(error).__name__, message=str(error))
        traceback.print_exc(file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
