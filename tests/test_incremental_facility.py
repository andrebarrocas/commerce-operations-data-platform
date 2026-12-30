"""Incremental Gold behavior against the independently built full SQL product."""

import copy
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from commerce_platform.generator import generate_events
from commerce_platform.incremental import store as product_store
from commerce_platform.incremental.model import document, validate_document
from commerce_platform.incremental.planner import plan
from commerce_platform.incremental.store import read_product, update
from commerce_platform.lake import run
from commerce_platform.references import FACILITIES

AS_OF = datetime(2026, 2, 1, tzinfo=UTC)


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def ingest(root, name, events, cutoff=AS_OF):
    path = root / f"{name}.jsonl"
    path.write_text("".join(json.dumps(e) + "\n" for e in events))
    return run(path, root / "lake", as_of=cutoff)


def pinned(source):
    return Path(source["artifacts"]["silver_events"]["path"]).parent / "manifest.json"


def parity(source, store, manifest=None):
    actual = read_product(manifest or store / "head.json").to_pylist()
    expected = pq.read_table(source["artifacts"]["facility_performance"]["path"]).to_pylist()

    def order(row):
        return row["facility_id"], row["window_start"]

    assert len(actual) == len(expected)
    for a, e in zip(sorted(actual, key=order), sorted(expected, key=order), strict=True):
        assert a.keys() == e.keys()
        for key, value in e.items():
            if isinstance(value, float):
                assert a[key] == pytest.approx(value, abs=1e-9, rel=0)
            else:
                assert a[key] == value


@pytest.fixture
def initial(tmp_path):
    early = generate_events(12, seed=40, start=datetime(2026, 1, 1, 23, 35, tzinfo=UTC))
    untouched = generate_events(4, seed=100, start=datetime(2026, 1, 7, 10, tzinfo=UTC))
    return early + untouched, ingest(tmp_path, "initial", early + untouched)


def correction(events):
    original = next(e for e in events if e["event_type"] == "PACKAGE_CREATED")
    fixed = copy.deepcopy(original)
    fixed.update(
        event_id="package-time-correction",
        entity_version=1
        + max(e["entity_version"] for e in events if e["entity_id"] == original["entity_id"]),
        correction_of_event_id=original["event_id"],
        event_timestamp=stamp(
            datetime.fromisoformat(original["event_timestamp"].replace("Z", "+00:00"))
            - timedelta(minutes=20)
        ),
        ingestion_timestamp="2026-01-20T00:00:00Z",
    )
    return fixed


def test_initial_publication_dry_run_and_exact_replay(tmp_path, initial):
    _, source = initial
    root = tmp_path / "facility"
    before = (tmp_path / "lake/head.json").read_bytes()
    proposed = plan(pinned(source), root)
    validate_document(proposed)
    assert not root.exists(), "A dry run must not create or publish a product store"
    result = update(pinned(source), root, expected_plan=proposed)
    validate_document(result["release"])
    assert set(result["release"]["partitions"]) == {"2026-01-01", "2026-01-02", "2026-01-07"}
    parity(source, root)
    original_files = sorted(str(p) for p in root.rglob("*"))
    again = update(pinned(source), root, expected_plan=proposed)
    assert again["reused"]
    assert again["metrics"]["parquet_bytes_written"] == 0
    assert again["metrics"]["transform_input_rows"] == 0
    assert sorted(str(p) for p in root.rglob("*")) == original_files
    assert (tmp_path / "lake/head.json").read_bytes() == before


def test_package_correction_updates_old_new_dates_and_dispatch_dependency(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    first = update(pinned(source), root)["release"]
    old_manifest = Path(first["manifest_path"])
    old_values = read_product(old_manifest)
    fixed = correction(events)
    changed = ingest(tmp_path, "correction", [fixed])
    proposed = plan(pinned(changed), root)
    assert proposed["changed_event_slots"] == 1
    assert proposed["affected_dates"] == ["2026-01-01", "2026-01-02"]
    assert proposed["affected_shipments"]
    result = update(pinned(changed), root, expected_plan=proposed)
    assert result["metrics"]["partitions_written"] == 2
    assert result["metrics"]["reused_partitions"] == 1
    assert result["release"]["partitions"]["2026-01-07"] == first["partitions"]["2026-01-07"]
    assert read_product(old_manifest).equals(old_values)
    parity(changed, root)


def test_late_new_orders_write_only_their_business_date(tmp_path, initial):
    _, source = initial
    root = tmp_path / "facility"
    first = update(pinned(source), root)["release"]
    late = generate_events(3, seed=500, start=datetime(2026, 1, 3, 9, tzinfo=UTC))
    for event in late:
        event["ingestion_timestamp"] = "2026-01-25T00:00:00Z"
    changed = ingest(tmp_path, "late", late)
    result = update(pinned(changed), root)
    assert result["plan"]["affected_dates"] == ["2026-01-03"]
    assert result["metrics"]["partitions_written"] == 1
    assert result["metrics"]["reused_partitions"] == 3
    assert result["metrics"]["source_files_read"] == 2  # Discovery is honestly a full old/new scan.
    for day, part in first["partitions"].items():
        assert result["release"]["partitions"][day] == part
    parity(changed, root)


def test_advanced_cutoff_reuses_files_but_materializes_new_updated_at(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    first = update(pinned(source), root)["release"]
    newer = ingest(tmp_path, "advanced", events, AS_OF + timedelta(days=1))
    result = update(pinned(newer), root)
    assert result["plan"]["affected_dates"] == []
    assert result["metrics"]["parquet_bytes_written"] == 0
    assert result["release"]["partitions"] == first["partitions"]
    assert all(
        r["updated_at"] == AS_OF + timedelta(days=1)
        for r in read_product(root / "head.json").to_pylist()
    )
    parity(newer, root)


def test_irrelevant_order_change_and_duplicates_do_not_rewrite_business_files(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    first = update(pinned(source), root)["release"]
    original = next(e for e in events if e["event_type"] == "ORDER_CREATED")
    fixed = copy.deepcopy(original)
    fixed.update(
        event_id="customer-correction",
        entity_version=3,
        correction_of_event_id=original["event_id"],
        ingestion_timestamp="2026-01-20T00:00:00Z",
    )
    fixed["payload"]["customer_id"] = "synthetic-corrected-customer"
    changed = ingest(tmp_path, "irrelevant", [fixed, *events[:5]])
    result = update(pinned(changed), root)
    assert result["plan"]["changed_event_slots"] == 1
    assert result["metrics"]["partitions_written"] == 0
    assert result["release"]["partitions"] == first["partitions"]
    parity(changed, root)


def test_known_future_correction_deletes_partition_then_reappears_at_next_cutoff(tmp_path):
    generated = generate_events(1)
    order = copy.deepcopy(next(e for e in generated if e["event_type"] == "ORDER_CREATED"))
    reserved = copy.deepcopy(next(e for e in generated if e["event_type"] == "INVENTORY_RESERVED"))
    order.update(event_timestamp="2026-01-01T23:58:00Z", ingestion_timestamp="2026-01-01T23:58:01Z")
    reserved.update(
        event_timestamp="2026-01-01T23:59:30Z", ingestion_timestamp="2026-01-01T23:59:31Z"
    )
    first_source = ingest(
        tmp_path, "first", [order, reserved], datetime(2026, 1, 2, 0, 0, 10, tzinfo=UTC)
    )
    root = tmp_path / "facility"
    first = update(pinned(first_source), root)["release"]
    future = copy.deepcopy(reserved)
    future.update(
        event_id="known-future-correction",
        entity_version=2,
        correction_of_event_id=reserved["event_id"],
        event_timestamp="2026-01-02T00:01:00Z",
        ingestion_timestamp="2026-01-02T00:00:20Z",
    )
    second = ingest(tmp_path, "future", [future], datetime(2026, 1, 2, 0, 0, 30, tzinfo=UTC))
    deleted = update(pinned(second), root)
    assert deleted["release"]["partitions"] == {}
    assert deleted["metrics"]["partitions_written"] == 0
    assert read_product(root / "head.json").num_rows == 0
    assert read_product(Path(first["manifest_path"])).num_rows == 1
    parity(second, root)
    third = ingest(tmp_path, "known", [future], datetime(2026, 1, 2, 0, 2, tzinfo=UTC))
    restored = update(pinned(third), root)
    assert set(restored["release"]["partitions"]) == {"2026-01-02"}
    parity(third, root)


def test_initial_empty_snapshot_is_typed_and_replayable(tmp_path):
    source = ingest(tmp_path, "empty", [])
    root = tmp_path / "facility"
    update(pinned(source), root)
    assert (
        read_product(root / "head.json").column_names
        == pq.read_table(source["artifacts"]["facility_performance"]["path"]).column_names
    )
    assert read_product(root / "head.json").num_rows == 0
    assert update(pinned(source), root)["reused"]


def test_failed_publication_resumes_without_changing_previous_head(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    update(pinned(source), root)
    previous = (root / "head.json").read_bytes()
    changed = ingest(tmp_path, "correction", [correction(events)])
    with pytest.raises(RuntimeError, match="before incremental publication"):
        update(pinned(changed), root, failpoint="before_publish")
    assert (root / "head.json").read_bytes() == previous
    update(pinned(changed), root)
    parity(changed, root)


def test_stale_plan_and_regressed_history_fail_closed(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    update(pinned(source), root)
    proposed = plan(pinned(source), root)
    changed = ingest(tmp_path, "correction", [correction(events)])
    previous = (root / "head.json").read_bytes()
    with pytest.raises(ValueError, match="Stale plan"):
        update(pinned(changed), root, expected_plan=proposed)
    assert (root / "head.json").read_bytes() == previous
    update(pinned(changed), root)
    with pytest.raises(ValueError, match="raw history regressed"):
        update(pinned(source), root)


def test_plan_identity_and_parent_are_checked(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    next_source = ingest(tmp_path, "correction", [correction(events)])
    proposed = plan(pinned(next_source), root)
    tampered = copy.deepcopy(proposed)
    tampered["affected_dates"] = []
    with pytest.raises(ValueError, match="Plan content differs"):
        update(pinned(next_source), root, expected_plan=tampered)
    assert not (root / "head.json").exists()
    update(pinned(source), root)
    before = (root / "head.json").read_bytes()
    with pytest.raises(ValueError, match="Stale plan"):
        update(pinned(next_source), root, expected_plan=proposed)
    assert (root / "head.json").read_bytes() == before


def test_dry_run_and_reader_reject_a_head_different_from_immutable_release(tmp_path, initial):
    _, source = initial
    root = tmp_path / "facility"
    update(pinned(source), root)
    modified = document(root / "head.json")
    modified["published_at"] = "2026-12-31T00:00:00Z"
    (root / "head.json").write_text(json.dumps(modified))
    with pytest.raises(ValueError, match="differs from its immutable manifest"):
        plan(pinned(source), root)
    with pytest.raises(ValueError, match="differs from its immutable manifest"):
        read_product(root / "head.json")


def test_cutoff_rewind_requires_a_separate_store(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    update(pinned(source), root)
    older = ingest(tmp_path, "same-history", events, AS_OF - timedelta(days=1))
    before = (root / "head.json").read_bytes()
    with pytest.raises(ValueError, match="Do not rewind"):
        update(pinned(older), root)
    assert (root / "head.json").read_bytes() == before


def test_reference_change_forces_rebuild_and_updates_origin_attributes(tmp_path, initial):
    _, source = initial
    root = tmp_path / "facility"
    first = update(pinned(source), root)["release"]
    references = copy.deepcopy(FACILITIES)
    references[0]["region"] = "PT-UPDATED-SYNTHETIC"
    result = update(pinned(source), root, facilities=references)
    assert "reference_hash_changed" in result["plan"]["full_rebuild_reasons"]
    assert result["metrics"]["partitions_written"] == len(first["partitions"])
    assert all(
        r["region"] == "PT-UPDATED-SYNTHETIC"
        for r in read_product(root / "head.json").to_pylist()
        if r["facility_id"] == references[0]["facility_id"]
    )


def test_corrupted_reused_partition_or_silver_blocks_release(tmp_path, initial):
    events, source = initial
    root = tmp_path / "facility"
    release = update(pinned(source), root)["release"]
    old_head = (root / "head.json").read_bytes()
    part = Path(release["partitions"]["2026-01-07"]["path"])
    content = part.read_bytes()
    part.write_bytes(b"corrupt")
    changed = ingest(tmp_path, "correction", [correction(events)])
    with pytest.raises(ValueError, match="Artifact size mismatch"):
        update(pinned(changed), root)
    assert (root / "head.json").read_bytes() == old_head
    part.write_bytes(content)
    silver = Path(changed["artifacts"]["silver_events"]["path"])
    silver.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="Artifact size mismatch"):
        update(pinned(changed), root)


def test_quality_failure_does_not_publish(tmp_path, initial, monkeypatch):
    _, source = initial
    root = tmp_path / "facility"
    original = product_store.compute

    def broken(context, spark=None):
        table = original(context, spark)
        rows = table.to_pylist()
        rows[0]["reserved_units"] = -1
        return type(table).from_pylist(rows, schema=table.schema)

    monkeypatch.setattr(product_store, "compute", broken)
    with pytest.raises(ValueError, match="quality gate failed"):
        update(pinned(source), root)
    assert not (root / "head.json").exists()


def test_partition_bound_refuses_large_impact(tmp_path, initial):
    _, source = initial
    with pytest.raises(ValueError, match="maximum affected partition"):
        plan(pinned(source), tmp_path / "facility", max_partitions=1)


def test_cli_plan_apply_and_logical_export(tmp_path, initial):
    _, source = initial
    root = tmp_path / "facility"
    saved = tmp_path / "plan.json"
    prefix = [sys.executable, "-m", "commerce_platform.cli"]
    common = ["--source-manifest", str(pinned(source)), "--store", str(root)]
    subprocess.run(
        [*prefix, "facility-plan", *common, "--output", str(saved)],
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert not root.exists()
    result = subprocess.run(
        [*prefix, "facility-update", *common, "--plan", str(saved)],
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert not json.loads(result.stdout)["reused"]
    export = tmp_path / "export.parquet"
    subprocess.run(
        [*prefix, "facility-read", "--manifest", str(root / "head.json"), "--output", str(export)],
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert pq.read_table(export).equals(read_product(root / "head.json"))
    assert document(saved)["kind"] == "facility_plan"
