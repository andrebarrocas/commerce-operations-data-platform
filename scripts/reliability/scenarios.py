"""Real process-failure scenarios shared by pytest and the measurement command."""

from __future__ import annotations

import hashlib
import json
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from commerce_platform.generator import generate_events
from commerce_platform.lake import run

from .process import Worker, require_lock_held
from .worker import verify_snapshot

AS_OF = datetime(2026, 2, 1, tzinfo=UTC)
CRASH_STAGES = ("after_silver", "before_head_replace", "after_head_replace", "after_commit")


class Fixture:
    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=False)
        self.directory = directory.resolve()
        self.lake = self.directory / "lake"
        baseline = generate_events(6, seed=42)
        new_b, new_c = generate_events(4, seed=7), generate_events(4, seed=99)
        self.events = {"base": baseline, "b": new_b + baseline[:2], "c": new_c + new_b[:2]}
        self.inputs = {}
        for name, events in self.events.items():
            path = self.directory / f"{name}.jsonl"
            content = b"".join((json.dumps(e, sort_keys=True) + "\n").encode() for e in events)
            if name == "b":
                content += b'{"malformed":\xff\n'
            path.write_bytes(content)
            self.inputs[name] = path
        self.baseline = run(
            self.inputs["base"], self.lake, as_of=AS_OF, expected_ids=self.ids("base")
        )

    def ids(self, *parts: str) -> set[str]:
        return {e["event_id"] for part in parts for e in self.events[part]}

    def writer(self, name: str, part: str, *pauses: str, expected: set[str]) -> Worker:
        return Worker(
            self.directory / name,
            {
                "role": "writer",
                "input": str(self.inputs[part]),
                "lake": str(self.lake),
                "as_of": AS_OF.isoformat(),
                "expected_ids": sorted(expected),
                "pauses": pauses,
            },
        )

    def reader(self) -> Worker:
        return Worker(self.directory / "reader", {"role": "reader", "lake": str(self.lake)})

    def head(self) -> dict[str, Any]:
        return json.loads((self.lake / "head.json").read_text())

    def reference(self, *parts: str) -> dict[str, Any]:
        path = self.directory / "combined.jsonl"
        path.write_bytes(b"".join(self.inputs[p].read_bytes() for p in parts))
        return run(path, self.directory / "reference", as_of=AS_OF, expected_ids=self.ids(*parts))

    def verify(self, report: dict[str, Any], reference: dict[str, Any], *parts: str) -> None:
        assert report["logical_hash"] == reference["logical_hash"], (
            "Recovered data differs from a clean rebuild"
        )
        assert report["metrics"]["accepted_unique"] == len(self.ids(*parts))
        assert report["metrics"]["pending_records"] == 0
        assert report["metrics"]["source_completeness"]["state"] == "pass"
        for name in ("duplicate_records", "records_rejected", "records_processed"):
            assert report["metrics"][name] == reference["metrics"][name]
        hashes = {hashlib.sha256(self.inputs[p].read_bytes()).hexdigest() for p in parts}
        assert set(report["sources"]) == hashes
        assert {p.stem for p in (self.lake / "raw").glob("*.jsonl")} == hashes
        verify_snapshot(self.lake, self.head())
        # Readers that pinned the old release must still be able to read it.
        verify_snapshot(self.lake, self.baseline)


def crash_recovery(directory: Path, stage: str) -> dict[str, Any]:
    if stage not in CRASH_STAGES:
        raise ValueError("Unknown crash boundary")
    fixture = Fixture(directory)
    expected = fixture.ids("base", "b")
    published = stage in {"after_head_replace", "after_commit"}
    original_attempts = set((fixture.lake / "runs").iterdir())
    with fixture.writer("crashing-writer", "b", stage, expected=expected) as process:
        process.wait("checkpoint", stage=stage)
        assert (fixture.head()["run_key"] != fixture.baseline["run_key"]) == published
        raw_hash = hashlib.sha256(fixture.inputs["b"].read_bytes()).hexdigest()
        assert (fixture.lake / "raw" / f"{raw_hash}.jsonl").read_bytes() == fixture.inputs[
            "b"
        ].read_bytes()
        if stage == "before_head_replace":
            temporaries = list(fixture.lake.glob(".head.json.*.tmp"))
            assert len(temporaries) == 1
            assert json.loads(temporaries[0].read_text())["run_key"] != fixture.head()["run_key"]
        kill_seconds = process.kill()
    assert not (fixture.directory / "crashing-writer/result.json").exists()
    attempts = set((fixture.lake / "runs").iterdir()) - original_attempts
    assert len(attempts) == 1
    assert not (next(iter(attempts)) / "failure.json").exists(), (
        "SIGKILL must bypass exception handlers"
    )
    verify_snapshot(fixture.lake, fixture.head())
    recovery_began = time.monotonic()
    # Resubmit only the OLD batch: the killed writer's new input must be
    # recovered from durable retained raw, not from a producer resubmission.
    recovered = run(fixture.inputs["base"], fixture.lake, as_of=AS_OF, expected_ids=expected)
    recovery_seconds = time.monotonic() - recovery_began
    assert recovered["reused"] == published
    reference = fixture.reference("base", "b")
    fixture.verify(recovered, reference, "base", "b")
    return {
        "scenario": f"sigkill_{stage}",
        "state": "pass",
        "signal": "SIGKILL",
        "exit_code": -9,
        "head_after_kill": "new" if published else "previous",
        "termination_ack_seconds": kill_seconds,
        "recovery_seconds": recovery_seconds,
        "reused_committed_release": recovered["reused"],
        "producer_resubmitted_new_batch": False,
        "accepted_unique": len(expected),
        "artifacts_verified": len(recovered["artifacts"]),
        "logical_hash": recovered["logical_hash"],
        "matches_clean_rebuild": True,
    }


def concurrent_writers(
    directory: Path, *, same_input: bool = False, kill_owner: bool = False
) -> dict[str, Any]:
    if same_input and kill_owner:
        raise ValueError("Use separate scenarios for duplicate publication and killed lock holder")
    fixture = Fixture(directory)
    parts = ("base", "b") if same_input else ("base", "b", "c")
    owner_stage = "after_silver" if kill_owner else "before_head_replace"
    began = time.monotonic()
    with ExitStack() as stack:
        owner = stack.enter_context(
            fixture.writer("owner", "b", owner_stage, expected=fixture.ids("base", "b"))
        )
        owner.wait("checkpoint", stage=owner_stage)
        require_lock_held(fixture.lake)  # No waiter exists yet: the owner must hold it.
        waiting = stack.enter_context(
            fixture.writer(
                "waiting", "b" if same_input else "c", "lock_acquired", expected=fixture.ids(*parts)
            )
        )
        waiting.wait("lock_contended")  # Actual LOCK_NB failure, not an elapsed-time guess.
        assert fixture.head()["run_key"] == fixture.baseline["run_key"]
        if kill_owner:
            owner.kill()
        else:
            owner.send()
            owner_result = owner.finish()
        waiting.wait("checkpoint", stage="lock_acquired")
        if not kill_owner:
            assert fixture.head()["run_key"] == owner_result["run_key"]
        waiting.send()
        result = waiting.finish()
    completion_seconds = time.monotonic() - began
    reference = fixture.reference(*parts)
    fixture.verify(result, reference, *parts)
    assert result["reused"] == same_input
    if same_input:
        assert len(list((fixture.lake / "runs").iterdir())) == 2, (
            "Identical publishers must not create a second release"
        )
    return {
        "scenario": "killed_lock_holder"
        if kill_owner
        else ("concurrent_identical_input" if same_input else "concurrent_distinct_batches"),
        "state": "pass",
        "actual_lock_contention_observed": True,
        "owner_killed": kill_owner,
        "waiting_writer_reused_release": result["reused"],
        "completion_seconds": completion_seconds,
        "accepted_unique": len(fixture.ids(*parts)),
        "artifacts_verified": len(result["artifacts"]),
        "logical_hash": result["logical_hash"],
        "matches_clean_rebuild": True,
    }


def readers_during_publication(directory: Path) -> dict[str, Any]:
    fixture = Fixture(directory)
    with ExitStack() as stack:
        reader = stack.enter_context(fixture.reader())
        reader.wait("snapshot", run_key=fixture.baseline["run_key"])
        writer = stack.enter_context(
            fixture.writer(
                "publisher",
                "b",
                "before_head_replace",
                "after_commit",
                expected=fixture.ids("base", "b"),
            )
        )
        writer.wait("checkpoint", stage="before_head_replace")
        require_lock_held(fixture.lake)
        reader.send("pin")
        reader.wait("pinned", run_key=fixture.baseline["run_key"])
        writer.send()
        writer.wait("checkpoint", stage="after_commit")
        current = fixture.head()
        assert current["run_key"] != fixture.baseline["run_key"]
        reader.send()
        reader.wait("pinned_verified", run_key=fixture.baseline["run_key"])
        reader.wait("snapshot", run_key=current["run_key"])
        writer.send()
        result = writer.finish()
        reader.send("stop")
        observations = reader.finish()
    assert observations["observed_run_keys"] == [fixture.baseline["run_key"], current["run_key"]]
    assert observations["verified_snapshots"] >= 2
    assert observations["pinned_snapshots_verified_after_publication"] == 1
    reference = fixture.reference("base", "b")
    fixture.verify(result, reference, "base", "b")
    return {
        "scenario": "reader_during_publication",
        "state": "pass",
        **observations,
        "artifacts_per_snapshot": len(result["artifacts"]),
        "matches_clean_rebuild": True,
        "logical_hash": result["logical_hash"],
    }
