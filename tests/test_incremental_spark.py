"""Actual PySpark parity, cross-date package context and microsecond time math."""

import copy
import os
import time
from datetime import UTC, datetime, timedelta

import pytest
from test_incremental_facility import correction, ingest, parity, pinned, stamp

from commerce_platform.generator import generate_events
from commerce_platform.incremental.model import ELIGIBLE
from commerce_platform.incremental.planner import prepare
from commerce_platform.incremental.store import update
from commerce_platform.quality import utc

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(
        os.environ.get("RUN_SPARK_TESTS") != "1", reason="Set RUN_SPARK_TESTS=1 with Java 17"
    ),
]


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("incremental-facility-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_spark_initial_and_corrected_partitions_match_full_sql(tmp_path, spark):
    events = generate_events(12, seed=40, start=datetime(2026, 1, 1, 23, 35, tzinfo=UTC))
    events += generate_events(4, seed=100, start=datetime(2026, 1, 7, 10, tzinfo=UTC))
    first_source = ingest(tmp_path, "initial", events)
    root = tmp_path / "facility"
    first = update(pinned(first_source), root, engine="spark", spark=spark)["release"]
    parity(first_source, root)
    next_source = ingest(tmp_path, "correction", [correction(events)])
    result = update(pinned(next_source), root, engine="spark", spark=spark)
    assert result["metrics"]["partitions_written"] == 2
    assert result["release"]["partitions"]["2026-01-07"] == first["partitions"]["2026-01-07"]
    parity(next_source, root)


def test_spark_latency_reads_package_context_outside_target_date_and_avoids_host_timezone(
    tmp_path, spark, monkeypatch
):
    cutoff = datetime(2026, 8, 1, tzinfo=UTC)
    events = generate_events(4, seed=55, start=datetime(2026, 7, 1, 23, 0, 0, 123456, tzinfo=UTC))
    first_source = ingest(tmp_path, "initial", events, cutoff)
    root = tmp_path / "facility"
    update(pinned(first_source), root, engine="spark", spark=spark)
    dispatched = next(e for e in events if e["event_type"] == "SHIPMENT_DISPATCHED")
    fixed = copy.deepcopy(dispatched)
    fixed.update(
        event_id="microsecond-dispatch-correction",
        correction_of_event_id=dispatched["event_id"],
        entity_version=1
        + max(e["entity_version"] for e in events if e["entity_id"] == dispatched["entity_id"]),
        event_timestamp=stamp(utc(dispatched["event_timestamp"]) + timedelta(microseconds=111111)),
        ingestion_timestamp="2026-07-20T00:00:00Z",
    )
    next_source = ingest(tmp_path, "correction", [fixed], cutoff)
    context = prepare(pinned(next_source), root, engine="spark")
    assert context.plan["affected_dates"] == ["2026-07-02"]
    assert any(
        r["event_type"] == "PACKAGE_CREATED"
        and utc(r["event_timestamp"]).date().isoformat() == "2026-07-01"
        for r in context.selected
    )
    eligible = [
        r
        for r in context.source.rows
        if r["event_type"] in ELIGIBLE
        and utc(r["event_timestamp"]).date().isoformat() == "2026-07-02"
    ]
    assert len(context.selected) > len(eligible)
    prior_tz = os.environ.get("TZ")
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    try:
        result = update(pinned(next_source), root, engine="spark", spark=spark)
        assert result["metrics"]["partitions_written"] == 1
        parity(next_source, root)
    finally:
        if prior_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = prior_tz
        time.tzset()
