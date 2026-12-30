"""Single-host manifest publication with immutable daily files and checked reuse."""

from __future__ import annotations

import fcntl
import hashlib
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from commerce_platform.lake import atomic_json, digest, sync_tree
from commerce_platform.products import _contract_table
from commerce_platform.quality import evaluate, utc

from .model import (
    CONTRACT,
    PRODUCT,
    checked_bytes,
    contract_hash,
    document,
    load_release,
    logical_table,
    schema,
    validate_document,
)
from .planner import prepare
from .transform import compute


def _keys(table: pa.Table) -> list[dict[str, str]]:
    return sorted(
        [
            {
                "facility_id": row["facility_id"],
                "window_start": utc(row["window_start"]).isoformat(),
            }
            for row in table.select(["facility_id", "window_start"]).to_pylist()
        ],
        key=lambda r: (r["facility_id"], r["window_start"]),
    )


def _read_partition(release: dict[str, Any], day: str, part: dict[str, Any]) -> pa.Table:
    path = Path(part["path"]).resolve()
    if not path.is_relative_to(Path(release["store_root"]).resolve() / "runs"):
        raise ValueError("Partition is outside the selected product store")
    content = checked_bytes(path, part["sha256"], part["bytes"])
    table = pq.read_table(pa.BufferReader(content)).cast(schema(physical=True), safe=True)
    if len(table) != part["row_count"] or _keys(table) != part["keys"]:
        raise ValueError("Partition rows differ from their manifest")
    if any(utc(r["window_start"]).date().isoformat() != day for r in part["keys"]):
        raise ValueError("Partition contains a different UTC date")
    _contract_table(logical_table(table, utc(release["as_of"])), PRODUCT)
    return table


def read_product(manifest_path: Path) -> pa.Table:
    """Pin exactly one release, verify listed files, overlay its snapshot cutoff."""
    release = load_release(manifest_path)
    if release["contract_hash"] != contract_hash():
        raise ValueError(
            "Logical contract changed; an explicit migration is required to read this release"
        )
    tables = [
        _read_partition(release, day, part) for day, part in sorted(release["partitions"].items())
    ]
    physical = (
        pa.concat_tables(tables)
        if tables
        else pa.Table.from_pylist([], schema=schema(physical=True))
    )
    result = _contract_table(logical_table(physical, utc(release["as_of"])), PRODUCT)
    return result.sort_by([("facility_id", "ascending"), ("window_start", "ascending")])


def update(
    source_path: Path,
    store: Path,
    *,
    engine: str = "duckdb",
    expected_plan: dict[str, Any] | None = None,
    facilities: list[dict[str, Any]] | None = None,
    max_partitions: int = 31,
    failpoint: str | None = None,
    spark: Any = None,
) -> dict[str, Any]:
    """Publish one independent product release; never mutate the source lake head."""
    if failpoint not in {None, "before_publish"}:
        raise ValueError("Unknown publication failpoint")
    began = time.perf_counter()
    store = store.resolve()
    store.mkdir(parents=True, exist_ok=True)
    with (store / ".publisher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        context = prepare(
            source_path, store, engine=engine, facilities=facilities, max_partitions=max_partitions
        )
        planned, previous = context.plan, context.previous
        release_id = digest(
            {
                k: planned[k]
                for k in (
                    "source",
                    "engine",
                    "build_fingerprint",
                    "reference_hash",
                    "contract_hash",
                )
            }
        )
        replay = previous is not None and previous["release_id"] == release_id
        if expected_plan is not None:
            validate_document(expected_plan)
            if expected_plan["kind"] != "facility_plan":
                raise ValueError("Expected a facility impact plan")
            identity = {k: v for k, v in expected_plan.items() if k not in {"plan_id", "metrics"}}
            if digest(identity) != expected_plan["plan_id"]:
                raise ValueError("Plan content differs from its identity")
            accepted_id = previous["applied_plan_id"] if replay and previous else planned["plan_id"]
            if expected_plan["plan_id"] != accepted_id:
                raise ValueError("Stale plan: source, parent, code, reference or engine changed")
        metrics = {
            **planned["metrics"],
            "reused_partition_bytes_verified": 0,
            "reused_partitions": 0,
            "partitions_written": 0,
            "parquet_bytes_written": 0,
            "transform_input_rows": 0,
            "transform_input_json_bytes": 0,
            "compute_seconds": 0.0,
            "quality_seconds": 0.0,
            "partition_write_seconds": 0.0,
            "rows_written": 0,
            "manifest_bytes_written": 0,
        }
        partitions = {}
        affected = set(planned["affected_dates"])
        if previous:
            for day, part in previous["partitions"].items():
                if replay or day not in affected:
                    _read_partition(previous, day, part)
                    metrics["reused_partition_bytes_verified"] += part["bytes"]
                    metrics["reused_partitions"] += 1
                    partitions[day] = part
        if replay:
            metrics["completion_seconds"] = time.perf_counter() - began
            return {"release": previous, "reused": True, "plan": planned, "metrics": metrics}
        compute_start = time.perf_counter()
        computed = compute(context, spark=spark)
        metrics["compute_seconds"] = time.perf_counter() - compute_start
        metrics["transform_input_rows"] = len(context.selected)
        from commerce_platform.lake import encoded

        metrics["transform_input_json_bytes"] = len(encoded(context.selected))
        attempt = store / "runs" / f"{release_id[:16]}-{uuid.uuid4().hex[:8]}"
        attempt.mkdir(parents=True)
        contract = document(CONTRACT)
        rows_by_date: dict[str, list[dict[str, Any]]] = {}
        for row in computed.to_pylist():
            day = utc(row["window_start"]).date().isoformat()
            if day not in affected:
                raise ValueError("Computation returned an undeclared output partition")
            rows_by_date.setdefault(day, []).append(row)
        for day in sorted(affected):
            quality_start = time.perf_counter()
            physical = pa.Table.from_pylist(rows_by_date.get(day, []), schema=schema(physical=True))
            logical = _contract_table(logical_table(physical, context.source.as_of), PRODUCT)
            checks = evaluate(
                logical.to_pylist(),
                contract["quality_rules"],
                now=context.source.as_of,
                references={"silver.facilities": context.facilities},
                expected_keys=context.expected.get(day, set()),
            )
            if any(c.state not in {"pass", "not_applicable"} for c in checks):
                raise ValueError("Incremental product quality gate failed")
            metrics["quality_seconds"] += time.perf_counter() - quality_start
            if not len(physical):
                continue  # The old partition, if any, is omitted: explicit replacement deletion.
            write_start = time.perf_counter()
            path = attempt / f"event_date={day}" / "part.parquet"
            path.parent.mkdir()
            pq.write_table(physical, path, compression="zstd")
            content = path.read_bytes()
            partitions[day] = {
                "path": str(path),
                "sha256": hashlib.sha256(content).hexdigest(),
                "bytes": len(content),
                "row_count": len(physical),
                "keys": _keys(physical),
                "quality": [c.to_dict() for c in checks],
            }
            metrics["partitions_written"] += 1
            metrics["parquet_bytes_written"] += len(content)
            metrics["rows_written"] += len(physical)
            metrics["partition_write_seconds"] += time.perf_counter() - write_start
        expected = {(f, h.isoformat()) for values in context.expected.values() for f, h in values}
        actual = [
            (r["facility_id"], r["window_start"]) for p in partitions.values() for r in p["keys"]
        ]
        if len(actual) != len(set(actual)) or set(actual) != expected:
            raise ValueError("Product population does not exactly cover the canonical source")
        metrics["completion_seconds"] = time.perf_counter() - began
        release = {
            "kind": "facility_release",
            "version": "1.0.0",
            "product": PRODUCT,
            "contract_version": contract["contract_version"],
            "contract_hash": planned["contract_hash"],
            "store_root": str(store),
            "manifest_path": str(attempt / "manifest.json"),
            "release_id": release_id,
            "parent_release_id": previous["release_id"] if previous else None,
            "source": context.source.identity,
            "engine": engine,
            "build_fingerprint": planned["build_fingerprint"],
            "reference_hash": planned["reference_hash"],
            "as_of": context.source.as_of.isoformat(),
            "published_at": datetime.now(UTC).isoformat(),
            "applied_plan_id": planned["plan_id"],
            "partitions": dict(sorted(partitions.items())),
            "completeness": {
                "state": "pass",
                "expected_rows": len(expected),
                "published_rows": len(actual),
            },
            "metrics": metrics,
        }
        validate_document(release)
        atomic_json(attempt / "manifest.json", release)
        sync_tree(attempt)
        if failpoint == "before_publish":
            raise RuntimeError("Injected failure before incremental publication")
        atomic_json(store / "head.json", release)
        # Include head publication/fsync in the caller's completion measurement.
        return {
            "release": release,
            "reused": False,
            "plan": planned,
            "metrics": {
                **metrics,
                "completion_seconds": time.perf_counter() - began,
                "manifest_bytes_written": (attempt / "manifest.json").stat().st_size
                + (store / "head.json").stat().st_size,
            },
        }
