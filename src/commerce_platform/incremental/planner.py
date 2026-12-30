"""Impact planning follows both old/new event times and package dependencies."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from commerce_platform.lake import digest
from commerce_platform.quality import utc
from commerce_platform.references import FACILITIES

from .model import (
    ELIGIBLE,
    PRODUCT,
    build_fingerprint,
    contract_hash,
    load_release,
    validate_document,
)
from .source import Source, load_source


def hour_key(row: dict[str, Any]) -> tuple[str, datetime]:
    return row["facility_id"], utc(row["event_timestamp"]).replace(
        minute=0, second=0, microsecond=0
    )


def package_ids(row: dict[str, Any]) -> set[str]:
    return set(json.loads(row["payload_json"])["package_ids"])


@dataclass
class Context:
    plan: dict[str, Any]
    source: Source
    previous: dict[str, Any] | None
    selected: list[dict[str, Any]]
    expected: dict[str, set[tuple[str, datetime]]]
    facilities: list[dict[str, Any]]


def prepare(
    source_path: Path,
    store: Path,
    *,
    engine: str = "duckdb",
    facilities: list[dict[str, Any]] | None = None,
    max_partitions: int = 31,
) -> Context:
    began = time.perf_counter()
    if engine not in {"duckdb", "spark"} or not 1 <= max_partitions <= 366:
        raise ValueError("Select duckdb/spark and a partition bound of 1..366")
    metrics: dict[str, Any] = {}
    source = load_source(source_path, metrics)
    previous = load_release(store / "head.json") if (store / "head.json").exists() else None
    if previous:
        if Path(previous["store_root"]).resolve() != store.resolve():
            raise ValueError("Product head belongs to a different store")
        if source.as_of < utc(previous["as_of"]):
            raise ValueError(
                "Do not rewind the current product cutoff; read an older immutable manifest instead"
            )
        prior = previous["source"]
        if not set(prior["raw_sources"]) <= set(source.identity["raw_sources"]):
            raise ValueError(
                "Source raw history regressed; use a new product store for an explicit lineage migration"
            )
        old = (
            source
            if prior == source.identity
            else load_source(Path(prior["manifest_path"]), metrics)
        )
        if old.identity != prior:
            raise ValueError("Retained previous source differs from the release's pinned identity")
    else:
        old = Source({}, [], source.as_of)
    reference = sorted(
        facilities if facilities is not None else FACILITIES, key=lambda r: r["facility_id"]
    )
    if len({r["facility_id"] for r in reference}) != len(reference):
        raise ValueError("Duplicate facility reference keys")
    fingerprint, ref_hash = build_fingerprint(engine), digest(reference)
    old_rows = {r["root_event_id"]: r for r in old.rows}
    new_rows = {r["root_event_id"]: r for r in source.rows}
    changed = {
        key for key in old_rows.keys() | new_rows.keys() if old_rows.get(key) != new_rows.get(key)
    }
    changed_rows = [rows[key] for key in changed for rows in (old_rows, new_rows) if key in rows]
    hours = {hour_key(r) for r in changed_rows if r["event_type"] in ELIGIBLE}
    packages = {r["package_id"] for r in changed_rows if r["event_type"] == "PACKAGE_CREATED"}
    shipments = {r["shipment_id"] for r in changed_rows if r["event_type"] == "SHIPMENT_DISPATCHED"}
    for row in [*old.rows, *source.rows]:
        if row["event_type"] == "SHIPMENT_DISPATCHED" and package_ids(row) & packages:
            hours.add(hour_key(row))
            shipments.add(row["shipment_id"])
    expected: dict[str, set[tuple[str, datetime]]] = {}
    for row in source.rows:
        if row["event_type"] in ELIGIBLE:
            group_key = hour_key(row)
            expected.setdefault(group_key[1].date().isoformat(), set()).add(group_key)
    reasons = []
    if previous is None:
        reasons.append("initial_snapshot")
    else:
        for key, value in (
            ("build_fingerprint", fingerprint),
            ("reference_hash", ref_hash),
            ("contract_hash", contract_hash()),
        ):
            if previous[key] != value:
                reasons.append(key + "_changed")
    dates = {hour.date().isoformat() for _, hour in hours}
    if reasons:
        dates |= set(expected) | (set(previous["partitions"]) if previous else set())
        hours |= {hour_key(r) for r in [*old.rows, *source.rows] if r["event_type"] in ELIGIBLE}
        shipments |= {
            r["shipment_id"] for r in source.rows if r["event_type"] == "SHIPMENT_DISPATCHED"
        }
    if len(dates) > max_partitions:
        raise ValueError("Impact exceeds the explicit maximum affected partition count")
    target = [
        r
        for r in source.rows
        if r["event_type"] in ELIGIBLE and utc(r["event_timestamp"]).date().isoformat() in dates
    ]
    dependencies = set().union(
        *(package_ids(r) for r in target if r["event_type"] == "SHIPMENT_DISPATCHED")
    )
    selected = {r["event_id"]: r for r in target}
    selected.update(
        {
            r["event_id"]: r
            for r in source.rows
            if r["event_type"] == "PACKAGE_CREATED" and r["package_id"] in dependencies
        }
    )
    rows = sorted(selected.values(), key=lambda r: r["event_id"])
    identity = {
        "kind": "facility_plan",
        "version": "1.0.0",
        "product": PRODUCT,
        "parent_release_id": previous["release_id"] if previous else None,
        "source": source.identity,
        "engine": engine,
        "build_fingerprint": fingerprint,
        "reference_hash": ref_hash,
        "contract_hash": contract_hash(),
        "changed_event_slots": len(changed),
        "affected_dates": sorted(dates),
        "affected_hours": [
            {"facility_id": f, "window_start": h.isoformat()} for f, h in sorted(hours)
        ],
        "affected_shipments": sorted(shipments),
        "selected_events": len(rows),
        "selection_sha256": digest(rows),
        "full_rebuild_reasons": reasons,
    }
    metrics["planning_seconds"] = time.perf_counter() - began
    plan = {**identity, "plan_id": digest(identity), "metrics": metrics}
    validate_document(plan)
    return Context(plan, source, previous, rows, expected, reference)


def plan(source_path: Path, store: Path, **options: Any) -> dict[str, Any]:
    """Read-only: does not create the output store, acquire a writer or publish."""
    return prepare(source_path, store, **options).plan
