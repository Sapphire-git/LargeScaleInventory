"""Check a candidate daily fact against signed Silver legs before publication."""

from functools import reduce
from operator import and_

from pyspark.sql import Window, functions as F

from inventory.gold import KEY, PAIR

# From the perspective of a warehouse, both sales and outbound transfers are debits.
COMPONENTS = {"receipt": "receipts", "sale": "sales", "return": "returns",
              "adjustment": "adjustments", "transfer_in": "transfer_in",
              "transfer_out": "transfer_out"}
LIMITS = ["reorder_point", "target_stock", "max_stock"]


def reconcile_daily(daily, legs, policies, first_day, last_day):
    """Check grain, continuity, activity by component and units through the cutoff."""
    c = F.col
    days = (last_day - first_day).days + 1
    pairs = policies.count()
    # Daily closes must link to the previous day even if there was no activity.
    history = Window.partitionBy(*PAIR).orderBy("event_date")
    facts = daily.withColumn("_previous", F.lag("closing").over(history))
    policy = policies.select(*PAIR, *[c(x).alias("_" + x) for x in LIMITS])
    facts = facts.join(policy, PAIR, "left")
    prior = (legs.where(c("event_date") < first_day).groupBy(*PAIR)
             .agg(F.sum("delta").alias("_prior")))
    facts = facts.join(prior, PAIR, "left")

    # Independently aggregate the in-range postings. Full join exposes orphan legs.
    active = legs.where(c("event_date").between(first_day, last_day))
    changes = active.groupBy(*KEY).agg(
        F.sum("delta").alias("_net"), F.count("*").alias("_count"),
        *[F.sum(F.when(c("leg") == leg, c("delta")).otherwise(0)).alias("_" + metric)
          for leg, metric in COMPONENTS.items()])
    joined = facts.join(changes, KEY, "full")
    valid = [
        c("event_date").between(first_day, last_day),
        c("opening") == F.when(c("event_date") == first_day,
                               F.coalesce(c("_prior"), F.lit(0))).otherwise(c("_previous")),
        c("closing") == c("opening") + c("net_change"),
        c("net_change") == F.coalesce(c("_net"), F.lit(0)),
        c("movement_count") == F.coalesce(c("_count"), F.lit(0)),
        c("stockout") == (c("closing") <= 0),
        c("negative") == (c("closing") < 0),
        c("reorder") == (c("closing") <= c("reorder_point")),
        c("reorder_units") == F.when(c("reorder"), c("target_stock") - c("closing")).otherwise(0),
        c("excess_units") == F.when(c("closing") > c("max_stock"),
                                    c("closing") - c("max_stock")).otherwise(0),
    ]
    valid.extend(c(k) == c("_" + k) for k in LIMITS)
    for metric in COMPONENTS.values():
        sign = -1 if metric in ("sales", "transfer_out") else 1
        valid.append(sign * c(metric) == F.coalesce(c("_" + metric), F.lit(0)))
    last = c("event_date") == last_day
    totals = joined.agg(
        F.count("*").alias("rows"), F.countDistinct(*KEY).alias("keys"),
        F.count_if(~F.coalesce(reduce(and_, valid), F.lit(False))).alias("invalid"),
        F.sum("movement_count").alias("movements"),
        F.sum("transfer_in").alias("transferred_in"),
        F.sum("transfer_out").alias("transferred_out"),
        F.sum(F.when(last, c("closing"))).alias("final_units"),
        F.count_if(last & c("stockout")).alias("final_stockouts"),
        F.count_if(last & c("negative")).alias("final_negative"),
        F.sum(F.when(last, c("reorder_units"))).alias("final_reorder_units"),
        F.sum(F.when(last, c("excess_units"))).alias("final_excess_units"),
    ).first().asDict()
    if (not pairs or totals["rows"] != pairs * days or totals["keys"] != totals["rows"]
            or totals["invalid"] or totals["transferred_in"] != totals["transferred_out"]):
        raise ValueError(f"Daily grain, carry-forward or movement reconciliation failed: {totals}")
    closing = (legs.where(c("event_date") <= last_day).groupBy(*PAIR)
               .agg(F.sum("delta").alias("balance")))
    final = daily.where(last).select(*PAIR, "closing")
    mismatch = (final.join(closing, PAIR, "full")
                .where(~c("closing").eqNullSafe(F.coalesce(c("balance"), F.lit(0)))))
    if mismatch.take(1):
        raise ValueError("Final site balances disagree with full Silver history")
    return {**totals, "pairs": pairs, "days": days,
            "first_day": first_day.isoformat(), "last_day": last_day.isoformat()}
