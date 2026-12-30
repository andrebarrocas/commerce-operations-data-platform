"""Logical/physical contracts and checked reads for the facility product."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from jsonschema import Draft202012Validator, FormatChecker

from commerce_platform.lake import _pairs, digest
from commerce_platform.products import ARROW_TYPES
from commerce_platform.quality import utc

ROOT = Path(__file__).resolve().parents[3]
PRODUCT = "facility_performance"
ELIGIBLE = {"INVENTORY_RESERVED", "INVENTORY_RELEASED", "PACKAGE_CREATED", "SHIPMENT_DISPATCHED"}
CONTRACT = ROOT / "contracts/products/facility_performance.json"
LAYOUT = ROOT / "contracts/incremental/facility.schema.json"


def document(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(), object_pairs_hook=_pairs)
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object")
    return value


def checked_bytes(path: Path, sha: str, size: int) -> bytes:
    if path.stat().st_size != size:
        raise ValueError(f"Artifact size mismatch: {path.name}")
    content = path.read_bytes()
    if hashlib.sha256(content).hexdigest() != sha:
        raise ValueError(f"Artifact checksum mismatch: {path.name}")
    return content


def validate_document(value: dict[str, Any]) -> None:
    Draft202012Validator(document(LAYOUT), format_checker=FormatChecker()).validate(value)


def load_release(path: Path) -> dict[str, Any]:
    result = document(path)
    validate_document(result)
    if result["kind"] != "facility_release":
        raise ValueError("Expected a published facility release")
    count = sum(p["row_count"] for p in result["partitions"].values())
    if (
        count != result["completeness"]["expected_rows"]
        or count != result["completeness"]["published_rows"]
    ):
        raise ValueError("Release completeness metadata differs from its partition population")
    if utc(result["as_of"]) != utc(result["source"]["as_of"]):
        raise ValueError("Release cutoff differs from its pinned source")
    root = Path(result["store_root"]).resolve()
    immutable = Path(result["manifest_path"]).resolve()
    if not immutable.is_relative_to(root / "runs") or document(immutable) != result:
        raise ValueError("Product head differs from its immutable manifest")
    return result


def contract_hash() -> str:
    return digest(document(CONTRACT))


def schema(*, physical: bool = False) -> pa.Schema:
    return pa.schema(
        [
            pa.field(c["name"], ARROW_TYPES[c["type"]], nullable=c["nullable"])
            for c in document(CONTRACT)["columns"]
            if not physical or c["name"] != "updated_at"
        ]
    )


def logical_table(physical: pa.Table, as_of: datetime) -> pa.Table:
    result = physical.cast(schema(physical=True), safe=True)
    result = result.append_column(
        "updated_at", pa.array([as_of] * len(result), type=ARROW_TYPES["timestamp"])
    )
    return result.cast(schema(), safe=True)


def build_fingerprint(engine: str) -> str:
    # Source snapshot code identity is separate. Only changes to this product's
    # implementation/layout force a full product rewrite.
    import importlib.metadata

    paths = [
        *sorted(Path(__file__).parent.glob("*.py")),
        CONTRACT,
        LAYOUT,
        ROOT / "sql/local/incremental_facility.sql",
        ROOT / "src/commerce_platform/products.py",
        ROOT / "src/commerce_platform/quality.py",
    ]
    versions = {name: importlib.metadata.version(name) for name in ("duckdb", "pyarrow")}
    if engine == "spark":
        versions["pyspark"] = importlib.metadata.version("pyspark")
    return digest(
        {
            "engine": engine,
            "versions": versions,
            "files": [
                (str(p.relative_to(ROOT)), hashlib.sha256(p.read_bytes()).hexdigest())
                for p in paths
            ],
        }
    )
