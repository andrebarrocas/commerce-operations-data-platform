"""Pin committed Silver and account for the full-snapshot discovery reads."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from commerce_platform.quality import utc

from .model import ELIGIBLE, checked_bytes, document


@dataclass
class Source:
    identity: dict[str, Any]
    rows: list[dict[str, Any]]
    as_of: datetime


def load_source(path: Path, metrics: dict[str, Any]) -> Source:
    manifest = document(path)
    if manifest.get("bounds") != [None, None]:
        raise ValueError("Use an unbounded committed canonical Silver snapshot")
    artifact = manifest["artifacts"]["silver_events"]
    silver = Path(artifact["path"]).resolve()
    pinned = silver.parent / "manifest.json"
    if document(pinned) != manifest:
        raise ValueError("Source head differs from its immutable committed manifest")
    if artifact["bytes"] > 256 * 1024 * 1024:
        raise ValueError("This bounded local coordinator accepts Silver files up to 256 MiB")
    content = checked_bytes(silver, artifact["sha256"], artifact["bytes"])
    rows = pq.read_table(pa.BufferReader(content)).to_pylist()
    if len(rows) != artifact["row_count"]:
        raise ValueError("Silver row count differs from its committed manifest")
    cutoff = utc(manifest["as_of"])
    ids, roots = set(), set()
    for row in rows:
        root = row.get("root_event_id")
        if not isinstance(root, str) or not root or root in roots or row["event_id"] in ids:
            raise ValueError("Silver must contain unique event IDs and unique logical root slots")
        ids.add(row["event_id"])
        roots.add(root)
        if utc(row["event_timestamp"]) > cutoff or utc(row["ingestion_timestamp"]) > cutoff:
            raise ValueError("Silver contains data beyond its declared cutoff")
        if row["event_type"] in ELIGIBLE and not row["facility_id"]:
            raise ValueError("Facility events require a facility ID")
    metrics["source_files_read"] = metrics.get("source_files_read", 0) + 1
    metrics["source_bytes_read"] = metrics.get("source_bytes_read", 0) + len(content)
    metrics["source_rows_read"] = metrics.get("source_rows_read", 0) + len(rows)
    return Source(
        {
            "manifest_path": str(pinned),
            "manifest_sha256": hashlib.sha256(pinned.read_bytes()).hexdigest(),
            "run_key": manifest["run_key"],
            "raw_sources": sorted(manifest["sources"]),
            "as_of": cutoff.isoformat(),
            "silver_path": str(silver),
            "silver_sha256": artifact["sha256"],
            "bytes": len(content),
            "row_count": len(rows),
        },
        rows,
        cutoff,
    )
