"""Checked daily balances, analyst views and a single immutable local export."""

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import DataFrame

from inventory.gold import SQL, daily_inventory
from inventory.gold_checks import reconcile_daily
from inventory.silver import Silver
from inventory.storage import write_checked


@dataclass(frozen=True)
class Gold:
    bronze: Path
    daily: DataFrame
    report: dict

    def analyses(self, as_of: date):
        """Return lazy query results. The trend covers the entire reporting interval."""
        metrics = self.report["daily"]
        if (type(as_of) is not date
                or not metrics["first_day"] <= as_of.isoformat() <= metrics["last_day"]):
            raise ValueError("Snapshot date outside the Gold interval")
        results = {}
        for name in ("warehouse_snapshot", "replenishment", "inventory_trend"):
            query = (SQL / f"{name}.sql").read_text(encoding="utf-8")
            args = {} if name == "inventory_trend" else {"as_of": as_of}
            results[name] = self.daily.sparkSession.sql(query, args=args, daily=self.daily)
        return results


@contextmanager
def gold_snapshot(silver: Silver, first_day: date, last_day: date):
    """Call inside silver_snapshot. Release daily storage even when the audit fails."""
    daily = daily_inventory(silver.legs, silver.policies, first_day, last_day)
    daily.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        metrics = reconcile_daily(daily, silver.legs, silver.policies, first_day, last_day)
        yield Gold(silver.bronze, daily, {"daily": metrics, "silver": silver.report})
    finally:
        daily.unpersist()


def export_gold(gold: Gold, output: Path):
    """Stage and verify daily Parquet and its audit together. Never replace a snapshot."""
    if output.absolute() != output.resolve() or output.resolve().is_relative_to(gold.bronze):
        raise ValueError("Use an independent direct local output path")
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".gold-") as temp:
        stage = Path(temp) / "snapshot"
        stage.mkdir()
        write_checked(gold.daily, stage / "daily")
        (stage / "_BALANCES.json").write_text(
            json.dumps(gold.report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        if output.exists() or output.is_symlink():
            raise FileExistsError(output)
        stage.rename(output)
