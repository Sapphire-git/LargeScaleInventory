"""Full-history daily reference model over validated Silver postings and policies."""

from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

SQL = Path(__file__).resolve().parents[2] / "sql"
PAIR = ["sku", "warehouse_id"]
KEY = [*PAIR, "event_date"]
MAX_DAYS = 366
MAX_ROWS = 2_000_000


def daily_inventory(legs, policies, first_day: date, last_day: date):
    """Include all prior legs in opening stock. Bound the grid before constructing it."""
    if type(first_day) is not date or type(last_day) is not date:
        raise TypeError("Use calendar dates with no time component")
    days = (last_day - first_day).days + 1
    if not 1 <= days <= MAX_DAYS:
        raise ValueError(f"Expected 1 to {MAX_DAYS} days")
    spark = legs.sparkSession
    if (spark.conf.get("spark.sql.session.timeZone") != "UTC"
            or spark.conf.get("spark.sql.ansi.enabled") != "true"):
        raise RuntimeError("Gold requires UTC and ANSI arithmetic")
    keys = policies.agg(F.count("*").alias("pairs"),
                        F.countDistinct(*PAIR).alias("distinct_pairs")).first()
    if not keys.pairs or keys.pairs != keys.distinct_pairs:
        raise ValueError("Empty, null or duplicate policy keys")
    if days * keys.pairs > MAX_ROWS:
        raise ValueError(f"Requested calendar exceeds {MAX_ROWS} rows")
    return spark.sql((SQL / "daily_inventory.sql").read_text(encoding="utf-8"),
                     args={"first_day": first_day, "last_day": last_day},
                     legs=legs, policies=policies)
