"""Compare two ways to calculate signed network changes by product."""

from pyspark.sql import functions as F


def with_salt(legs):
    """Split by event, keeping the two sides of a transfer in one bucket."""
    return legs.withColumn("salt", F.pmod(F.xxhash64("event_id"), F.lit(8)))


def direct(legs):
    return legs.groupBy("sku").agg(F.sum("delta").alias("net"))


def salted(legs):
    partial = with_salt(legs).groupBy("sku", "salt").agg(F.sum("delta").alias("subtotal"))
    return partial.groupBy("sku").agg(F.sum("subtotal").alias("net"))


def require_equal(left, right):
    """Spark compares exceptAll inputs by position. Check names and types first."""
    if left.dtypes != right.dtypes:
        raise ValueError("Different output columns or types")
    count = left.count()
    if (right.count() != count or left.exceptAll(right).take(1)
            or right.exceptAll(left).take(1)):
        raise ValueError("Different result rows")
    return count
