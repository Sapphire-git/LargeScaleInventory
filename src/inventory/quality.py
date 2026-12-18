"""Silver lookup checks and one deterministic decision per source occurrence."""

from functools import reduce
from operator import or_

from pyspark.sql import Window, functions as F

KEYS = {
    "categories": ["category_id"], "suppliers": ["supplier_id"],
    "products": ["sku"], "warehouses": ["warehouse_id"],
    "policies": ["sku", "warehouse_id"],
}
LABELS = {"categories": ["category_name"], "suppliers": ["supplier_name", "country"],
          "products": ["product_name", "category_id", "supplier_id"],
          "warehouses": ["country", "facility_type"], "policies": []}
REFERENCES = [
    ("products", "categories", "category_id"), ("products", "suppliers", "supplier_id"),
    ("policies", "products", "sku"), ("policies", "warehouses", "warehouse_id"),
]
KINDS = ("receipt", "sale", "return", "adjustment", "transfer")
PAYLOAD = ("kind", "sku", "warehouse_id", "destination_id", "quantity", "event_ts", "channel")


def _blank(field):
    return F.col(field).isNull() | F.col(field).rlike(r"^\s*$")


def validate_dimensions(tables):
    """Fail the entire snapshot for ambiguous, incomplete or unreferenced lookups."""
    checks = []
    for name, keys in KEYS.items():
        bad = reduce(or_, map(_blank, keys + LABELS[name]))
        if name == "policies":
            bounds = F.expr("0 <= reorder_point AND reorder_point < target_stock "
                            "AND target_stock <= max_stock")
            bad = bad | ~F.coalesce(bounds, F.lit(False))
        checks.append(tables[name].agg(
            F.lit(name).alias("table"), F.count("*").alias("rows"),
            F.countDistinct(*keys).alias("keys"), F.count_if(bad).alias("invalid")))
    counts = {}
    for stat in reduce(lambda a, b: a.unionByName(b), checks).collect():
        if not stat.rows or stat.keys != stat.rows or stat.invalid:
            raise ValueError(f"Empty, duplicate or invalid {stat.table} dimension")
        counts[stat.table] = stat.rows

    missing = [
        tables[child].join(tables[parent].select(key), key, "left_anti")
        .select(F.lit(f"{child}.{key}").alias("reference"))
        for child, parent, key in REFERENCES
    ]
    orphan = reduce(lambda a, b: a.unionByName(b), missing).first()
    if orphan:
        raise ValueError(f"Missing reference for {orphan.reference}")
    return counts


def _utc(name):
    # Require the source's exact second-resolution Z format, even under ANSI mode.
    value = F.col(name)
    return F.when(value.rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"),
                  F.try_to_timestamp(value, F.lit("yyyy-MM-dd'T'HH:mm:ssX")))


def _check_rows(events, tables):
    policies = tables["policies"].select("sku", "warehouse_id")
    checked = (events.withColumns({k: _utc(k) for k in ("event_ts", "ingested_at")})
               .join(tables["products"].select("sku").withColumn("_product", F.lit(True)),
                     "sku", "left")
               .join(tables["warehouses"].select("warehouse_id").withColumn("_site", F.lit(True)),
                     "warehouse_id", "left")
               .join(policies.withColumn("_origin", F.lit(True)), ["sku", "warehouse_id"], "left")
               .join(policies.withColumnRenamed("warehouse_id", "destination_id")
                     .withColumn("_destination", F.lit(True)), ["sku", "destination_id"], "left"))
    kind, quantity, dest = map(F.col, ("kind", "quantity", "destination_id"))
    transfer = kind == "transfer"
    bad_type = F.col("type_error") if "type_error" in events.columns else F.lit(False)
    problem = (
        F.when(bad_type, "invalid_type")
        .when(_blank("event_id"), "missing_event_id")
        .when(_blank("sku"), "missing_sku")
        .when(_blank("warehouse_id"), "missing_warehouse")
        .when(kind.isNull() | ~kind.isin(*KINDS), "invalid_kind")
        .when(F.col("event_ts").isNull() | F.col("ingested_at").isNull(), "invalid_timestamp")
        .when(F.col("event_ts") > F.col("ingested_at"), "future_event")
        .when(quantity.isNull() | (quantity == 0) | ((kind != "adjustment") & (quantity < 0)),
              "invalid_quantity")
        .when((kind == "sale") & _blank("channel"), "missing_channel")
        .when(~transfer & dest.isNotNull(), "unexpected_destination")
        .when(transfer & _blank("destination_id"), "missing_destination")
        .when(transfer & (dest == F.col("warehouse_id")), "self_transfer")
        .when(F.col("_product").isNull(), "unknown_sku")
        .when(F.col("_site").isNull(), "unknown_warehouse")
        .when(F.col("_origin").isNull(), "ineligible_origin")
        .when(transfer & F.col("_destination").isNull(), "ineligible_destination")
    )
    return (checked.withColumn("_problem", problem)
            .drop("_product", "_site", "_origin", "_destination")
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("is_late", F.to_date("ingested_at") > F.col("event_date")))


def classify(events, tables):
    """Compare all supplied batches together. Keep lineage and the first failure reason."""
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise RuntimeError("Expected UTC for Silver")
    validate_dimensions(tables)
    checked = _check_rows(events, tables)
    by_id = Window.partitionBy("event_id")
    valid = F.col("_problem").isNull()
    payload = F.when(valid, F.struct(*PAYLOAD))
    arrival = F.struct("ingested_at", "batch_id", "row_position")
    # Min/max on a typed struct detect any difference without lossy concatenation.
    # Invalid rows contribute nulls to the window aggregates and cannot poison a valid ID.
    ranked = checked.withColumns({
        "_low": F.min(payload).over(by_id), "_high": F.max(payload).over(by_id),
        "_first": F.min(F.when(valid, arrival)).over(by_id),
    })
    reason = (F.when(~valid, F.col("_problem"))
              .when(~F.col("_low").eqNullSafe(F.col("_high")), "conflicting_id")
              .when(arrival != F.col("_first"), "identical_replay"))
    return (ranked.withColumn("reason", reason)
            .withColumn("status", F.when(F.col("reason").isNull(), "accepted")
                        .when(F.col("reason") == "identical_replay", "duplicate")
                        .otherwise("quarantined"))
            .drop("_low", "_high", "_first", "_problem"))


def reconcile(decisions, expected_rows):
    """Check multiplicity after joins and return a bounded, reason-level quality report."""
    accepted = F.col("status") == "accepted"
    stats = decisions.agg(
        F.count("*").alias("rows"),
        F.countDistinct("batch_id", "row_position").alias("occurrences"),
        F.countDistinct(F.when(accepted, F.col("event_id"))).alias("unique_events"),
        F.count_if(accepted & F.col("is_late")).alias("late_accepted"),
        F.count_if(accepted & (F.col("kind") == "transfer")).alias("transfers"),
    ).first()
    counts = dict(accepted=0, duplicate=0, quarantined=0)
    reasons = {}
    for group in decisions.groupBy("status", "reason").count().limit(64).collect():
        if group.status not in counts:
            raise ValueError("Unknown classification")
        counts[group.status] += group["count"]
        if group.reason is not None:
            reasons[group.reason] = group["count"]
    if (stats.rows != expected_rows or stats.occurrences != expected_rows
            or sum(counts.values()) != expected_rows or stats.unique_events != counts["accepted"]):
        raise ValueError("Silver occurrence or accepted ID reconciliation failed")
    return {"source": expected_rows, **counts, "reasons": reasons,
            "late_accepted": stats.late_accepted, "transfers": stats.transfers}
