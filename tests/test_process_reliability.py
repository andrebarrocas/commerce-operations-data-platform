"""POSIX process-level guarantees. No AWS, Spark, credentials or network access."""

import os

import pytest

from scripts.reliability import scenarios

pytestmark = [
    pytest.mark.process,
    pytest.mark.integration,
    pytest.mark.skipif(os.name != "posix", reason="Local publisher uses POSIX flock and rename"),
]


@pytest.mark.parametrize("stage", scenarios.CRASH_STAGES)
def test_sigkill_retains_raw_and_recovers_identical_products(tmp_path, stage):
    result = scenarios.crash_recovery(tmp_path / stage, stage)
    assert result["artifacts_verified"] == 22
    assert result["producer_resubmitted_new_batch"] is False


@pytest.mark.parametrize("same_input", [False, True], ids=["distinct_batches", "same_input"])
def test_concurrent_publishers_serialize_without_losing_batches(tmp_path, same_input):
    result = scenarios.concurrent_writers(tmp_path / "writers", same_input=same_input)
    assert result["actual_lock_contention_observed"]
    assert result["waiting_writer_reused_release"] == same_input


def test_sigkill_of_lock_holder_unblocks_waiter_and_retains_both_batches(tmp_path):
    result = scenarios.concurrent_writers(tmp_path / "killed-owner", kill_owner=True)
    assert result["owner_killed"]
    assert result["matches_clean_rebuild"]


def test_reader_observes_complete_old_and_new_releases(tmp_path):
    result = scenarios.readers_during_publication(tmp_path / "reader")
    assert result["pinned_snapshots_verified_after_publication"] == 1
    assert len(result["observed_run_keys"]) == 2
