"""Recompute each real history prefix, then challenge reconciliation with corrupt facts."""

from datetime import date
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests")]
from inventory.bronze import ingest
from inventory.delivery import write_delivery
from inventory.gold import daily_inventory
from inventory.gold_checks import reconcile_daily
from inventory.runtime import local_session
from inventory.silver import silver_snapshot
from test_acceptance import ORIGINAL, REVISED

FIRST, LAST = date(2026, 1, 1), date(2026, 1, 2)


class FullHistoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        folder = Path(tmp.name)
        ingest(cls.spark, write_delivery(cls.spark, folder), folder / "bronze")
        cls.bronze = folder / "bronze" / "tiny"

    def test_three_source_prefixes_match_hand_ledger(self):
        batches = ["tiny-base", "tiny-replay", "tiny-late"]
        for index, expected in enumerate((ORIGINAL, ORIGINAL, REVISED), 1):
            with self.subTest(prefix=index), silver_snapshot(
                    self.spark, self.bronze, batches=batches[:index]) as silver:
                daily = daily_inventory(silver.legs, silver.policies, FIRST, LAST).cache()
                try:
                    report = reconcile_daily(daily, silver.legs, silver.policies, FIRST, LAST)
                    rows = daily.orderBy("event_date", "warehouse_id").collect()
                    self.assertEqual([(r.event_date.day, r.warehouse_id, r.closing) for r in rows],
                                     [(d, w, n) for d, pair in expected.items()
                                      for w, n in zip(("A", "B"), pair)])
                    self.assertEqual([r.opening for r in rows], [0, 0, *expected[1]])
                    self.assertEqual([r.transfer_in for r in rows], [0, 2, 0, 0])
                    self.assertEqual([r.transfer_out for r in rows], [2, 0, 0, 0])
                    self.assertEqual(report["final_units"], sum(expected[2]))
                    self.assertEqual(report["movements"], silver.report["legs"])
                    print("Gold", batches[index-1], [r.closing for r in rows], flush=True)
                finally:
                    daily.unpersist()

    def test_audit_rejects_equal_network_total_with_wrong_sites(self):
        with silver_snapshot(self.spark, self.bronze) as silver:
            daily = daily_inventory(silver.legs, silver.policies, FIRST, LAST)
            wrong = daily.withColumn("closing", F.col("closing") +
                                     F.when(F.col("warehouse_id") == "A", 1).otherwise(-1))
            with self.assertRaisesRegex(ValueError, "reconciliation"):
                reconcile_daily(wrong, silver.legs, silver.policies, FIRST, LAST)

    def test_audit_rejects_a_missing_quiet_day(self):
        with silver_snapshot(self.spark, self.bronze) as silver:
            daily = daily_inventory(silver.legs, silver.policies, FIRST, LAST)
            with self.assertRaisesRegex(ValueError, "reconciliation"):
                reconcile_daily(daily.where("movement_count > 0"), silver.legs,
                                silver.policies, FIRST, LAST)
