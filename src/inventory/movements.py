"""Turn a resolved business event into one or two signed inventory changes."""

from pyspark.sql import functions as F

LINEAGE = ["event_id", "sku", "event_date", "kind", "batch_id", "row_position"]


def movement_legs(decisions):
    """One explode makes an accepted transfer indivisible at the event boundary."""
    kind, quantity = F.col("kind"), F.col("quantity")

    def leg(site, name, delta):
        return F.struct(F.col(site).alias("warehouse_id"), name.alias("leg"),
                        delta.alias("delta"))

    transfer = F.array(
        leg("warehouse_id", F.lit("transfer_out"), -quantity),
        leg("destination_id", F.lit("transfer_in"), quantity),
    )
    other = F.array(leg("warehouse_id", kind,
                        F.when(kind == "sale", -quantity).otherwise(quantity)))
    return (decisions.where(F.col("status") == "accepted")
            .select(*LINEAGE, F.explode(F.when(kind == "transfer", transfer)
                                        .otherwise(other)).alias("movement"))
            .select(*LINEAGE, "movement.*"))


def validate_legs(decisions, legs, counts):
    """Check each expected endpoint and amount, including entirely missing events."""
    # A full join exposes extra postings, lost events and incorrect lineage.
    events = (decisions.where("status = 'accepted'")
              .select(*LINEAGE, "quantity", "destination_id",
                      F.col("warehouse_id").alias("origin")))
    paired = events.join(legs, LINEAGE, "full")
    transfer = F.col("kind") == "transfer"
    site, name, delta, qty = map(F.col, ("warehouse_id", "leg", "delta", "quantity"))
    debit = ((site == F.col("origin")) & (name == "transfer_out") & (delta == -qty))
    credit = ((site == F.col("destination_id")) & (name == "transfer_in") & (delta == qty))
    ordinary = ((site == F.col("origin")) & (name == F.col("kind"))
                & (delta == F.when(name == "sale", -qty).otherwise(qty)))
    checks = paired.groupBy("event_id").agg(
        F.count("*").alias("n"),
        F.count_if(transfer & debit).alias("debits"),
        F.count_if(transfer & credit).alias("credits"),
        F.count_if(~transfer & ordinary).alias("single"),
    )
    valid = F.expr("(n = 1 AND single = 1) OR (n = 2 AND debits = 1 AND credits = 1)")
    result = checks.agg(F.count("*").alias("events"), F.count_if(~valid).alias("invalid"),
                        F.coalesce(F.sum("n"), F.lit(0)).alias("legs")).first()
    if (result.invalid or result.events != counts["accepted"]
            or result.legs != counts["accepted"] + counts["transfers"]):
        raise ValueError("Movement conservation or event coverage failed")
    return result.legs
