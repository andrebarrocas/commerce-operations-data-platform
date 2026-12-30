"""Bounded affected-partition computation in SQL or actual optional PySpark."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import duckdb
import pyarrow as pa

from .model import ROOT, schema
from .planner import Context

FIELDS = (
    "event_type",
    "event_timestamp",
    "facility_id",
    "shipment_id",
    "package_id",
    "payload_json",
)


def compute(context: Context, spark: Any = None) -> pa.Table:
    if not context.selected:
        return pa.Table.from_pylist([], schema=schema(physical=True))
    if context.plan["engine"] == "spark":
        return _spark(context, spark)
    with duckdb.connect(":memory:") as connection:
        connection.execute("SET TimeZone='UTC'")
        connection.execute("SET threads=2")
        connection.register(
            "selected_events",
            pa.Table.from_pylist(
                context.selected, schema=pa.schema([(f, pa.string()) for f in FIELDS])
            ),
        )
        connection.register("reference_facilities", pa.Table.from_pylist(context.facilities))
        connection.register(
            "affected_dates",
            pa.table({"day": pa.array(context.plan["affected_dates"], pa.string())}),
        )
        result = connection.execute(
            (ROOT / "sql/local/incremental_facility.sql").read_text()
        ).to_arrow_table()
    return result.cast(schema(physical=True), safe=True)


def _spark(context: Context, session: Any) -> pa.Table:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, StringType, StructField, StructType

    owned = session is None
    spark = session or (
        SparkSession.builder.master("local[2]")
        .appName("incremental-facility")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = spark.createDataFrame(
            [{f: r[f] for f in FIELDS} for r in context.selected],
            StructType([StructField(f, StringType(), True) for f in FIELDS]),
        ).withColumn("event_at", F.to_timestamp("event_timestamp"))
        packages = events.where("event_type='PACKAGE_CREATED'").select(
            "package_id", F.col("event_at").alias("created_at")
        )
        dispatches = events.where("event_type='SHIPMENT_DISPATCHED'").select(
            "shipment_id",
            F.col("event_at").alias("dispatched_at"),
            F.explode(
                F.from_json(
                    F.get_json_object("payload_json", "$.package_ids"), ArrayType(StringType())
                )
            ).alias("package_id"),
        )
        latency = (
            dispatches.join(packages, "package_id", "left")
            .groupBy("shipment_id", "dispatched_at")
            .agg(F.min("created_at").alias("created_at"))
        )
        latency = latency.select(
            "shipment_id",
            ((F.unix_micros("dispatched_at") - F.unix_micros("created_at")) / F.lit(1e6)).alias(
                "seconds"
            ),
        )
        references = spark.createDataFrame(
            [(r["facility_id"], r["country"], r["region"]) for r in context.facilities],
            "facility_id string, country string, region string",
        )
        target = events.where(
            F.to_date("event_at").cast("string").isin(context.plan["affected_dates"])
        )
        target = target.join(references, "facility_id").join(latency, "shipment_id", "left")
        quantity = F.get_json_object("payload_json", "$.quantity").cast("long")
        result = (
            target.withColumn("window_start", F.date_trunc("hour", "event_at"))
            .groupBy("facility_id", "country", "region", "window_start")
            .agg(
                F.count("*").alias("facility_volume_1h"),
                F.sum(
                    F.when(F.col("event_type") == "INVENTORY_RESERVED", quantity).otherwise(0)
                ).alias("reserved_units"),
                F.sum(
                    F.when(F.col("event_type") == "INVENTORY_RELEASED", quantity).otherwise(0)
                ).alias("released_units"),
                F.sum(F.when(F.col("event_type") == "PACKAGE_CREATED", 1).otherwise(0)).alias(
                    "packages_created"
                ),
                F.sum(F.when(F.col("event_type") == "SHIPMENT_DISPATCHED", 1).otherwise(0)).alias(
                    "shipments_dispatched"
                ),
                F.avg(F.when(F.col("event_type") == "SHIPMENT_DISPATCHED", F.col("seconds"))).alias(
                    "avg_dispatch_latency_seconds"
                ),
            )
            .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 HOUR"))
        )
        result = result.select(*schema(physical=True).names).orderBy("facility_id", "window_start")
        # PySpark collect() can turn timestamp values into host-local naive
        # datetimes. Collect exact epoch microseconds instead of relabelling them.
        for name in ("window_start", "window_end"):
            result = result.withColumn(name, F.unix_micros(name))
        rows = [r.asDict() for r in result.limit(100001).collect()]
        if len(rows) > 100000:
            raise ValueError("Bounded coordinator output exceeds 100,000 facility-hour rows")
        for row in rows:
            for name in ("window_start", "window_end"):
                row[name] = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=row[name])
        return pa.Table.from_pylist(rows, schema=schema(physical=True))
    finally:
        if owned:
            spark.stop()
