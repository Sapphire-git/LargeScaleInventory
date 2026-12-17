"""Reproducible source DataFrames. No files or permanent views are created."""

from dataclasses import asdict
from pathlib import Path

from pyspark.sql import functions as F

from inventory.catalog import dimensions, key, site
from inventory.profiles import available, plan
from inventory.tiny import tiny_batches

DEFAULT_SEED = 20261217
EVENT_SCHEMA = """
    batch_id STRING, row_position BIGINT, event_id STRING, kind STRING,
    warehouse_id STRING, quantity BIGINT, event_ts STRING, ingested_at STRING,
    destination_id STRING, channel STRING, sku STRING
"""


def _tiny(spark):
    rows = [dict(batch_id=batch.batch_id, row_position=i, **asdict(event))
            for batch in tiny_batches() for i, event in enumerate(batch.events)]
    return spark.createDataFrame(rows, EVENT_SCHEMA)


def _events(spark, name, profile, seed, partitions):
    """Derive each payload from its logical ID, independent of partition order."""
    row = F.col("id")
    slot = row % 1000
    # Each group has one repeated occurrence and one changed occurrence.
    logical = F.when(slot.isin(1, 3), row - 1).otherwise(row)

    def bucket(label, modulus):
        return F.pmod(F.xxhash64(logical, F.lit(seed), F.lit(label)), F.lit(modulus))

    # Approximately 60% of rows target SKU-1. Other SKUs share the remainder.
    product = F.when(bucket("hot", 100) < 60, 1).otherwise(
        2 + bucket("product", profile.products - 1))
    origin = bucket("site", profile.sites)
    target = (origin + 1 + bucket("route", profile.sites - 1)) % profile.sites
    draw = bucket("kind", 100)
    kind = (F.when(slot == 8, "transfer")
            .when(draw < 20, "receipt").when(draw < 75, "sale")
            .when(draw < 83, "return").when(draw < 90, "adjustment")
            .otherwise("transfer"))
    quantity = (F.when(kind == "receipt", 5 + bucket("receipt", 16))
                .when(kind == "adjustment", F.when(bucket("sign", 2) == 0, -1).otherwise(1))
                .otherwise(1 + bucket("units", 5)))
    # In a conflict even -1 must become a DIFFERENT valid quantity.
    units = F.when(slot == 5, 0).when(slot == 3, quantity + 2).otherwise(quantity)
    channel = F.when(bucket("channel", 2) == 0, "web").otherwise("store")
    # UTC midnight 2026-01-01. Keep regular arrivals on their event date.
    instant = 1767225600 + bucket("day", 28) * 86400 + bucket("second", 23 * 3600)
    delay = F.when(slot == 7, 2 * 86400).when(slot.isin(1, 3), 1800).otherwise(60)
    fmt = "yyyy-MM-dd'T'HH:mm:ss'Z'"
    batch = f"{name}-{seed}"
    return spark.range(profile.rows, numPartitions=partitions).select(
        F.lit(batch).alias("batch_id"), row.alias("row_position"),
        key(batch + "-", logical).alias("event_id"), kind.alias("kind"),
        F.when(slot == 9, "UNKNOWN").otherwise(site(origin)).alias("warehouse_id"),
        units.cast("long").alias("quantity"),
        F.from_unixtime(instant, fmt).alias("event_ts"),
        F.from_unixtime(instant + delay, fmt).alias("ingested_at"),
        F.when(kind == "transfer", F.when(slot == 8, site(origin)).otherwise(site(target)))
        .alias("destination_id"),
        F.when(kind == "sale", channel).alias("channel"),
        F.when(slot == 4, F.lit(None)).when(slot == 6, "SKU-UNKNOWN")
        .otherwise(key("SKU-", product)).alias("sku"),
    )


def source_frames(spark, name="tiny", seed=DEFAULT_SEED, *, allow_scale=False,
                  partitions=None):
    """Return dimensions plus one raw event frame with stable occurrence keys."""
    if spark.sparkContext.master not in {"local[1]", "local[2]"}:
        raise RuntimeError("Expected a bounded local Spark session")
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise RuntimeError("UTC is required to format source timestamps")
    profile = plan(name, seed, available(Path.cwd()), allow_scale=allow_scale)
    if partitions is not None and (type(partitions) is not int or not 1 <= partitions <= 64):
        raise ValueError("Expected 1 to 64 input partitions")
    if name == "tiny":
        events = _tiny(spark)
    else:
        events = _events(spark, name, profile, seed, partitions)
    return {**dimensions(spark, name), "events": events}


def summary(events):
    """One small aggregate for the CLI. No event collection or export."""
    return events.selectExpr(
        "count(*) AS occurrences",
        "count_if(sku = 'SKU-1') AS hot",
        "count_if(sku IS NULL) AS null_sku",
        "count_if(quantity = 0) AS zero_units",
        "count_if(sku = 'SKU-UNKNOWN') AS missing_product",
        "count_if(warehouse_id = 'UNKNOWN') AS missing_site",
        "count_if(destination_id = warehouse_id) AS self_transfer",
        "count_if(substr(ingested_at,1,10) > substr(event_ts,1,10)) AS late_arrivals",
    ).first().asDict()
