"""A real local Spark test. Missing PySpark or Java is a failure, never a skip."""

from datetime import date
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests")]
from inventory.runtime import local_session
from inventory.tiny_check import tiny_closes
from test_acceptance import ORIGINAL, REVISED


class TinySparkBalances(unittest.TestCase):
    def test_daily_closes_replay_and_late_sale(self):
        spark = local_session()
        self.addCleanup(spark.stop)
        self.assertEqual(spark.version, "4.0.1")
        self.assertIn(spark.sparkContext.master, ("local[1]", "local[2]"))
        rows = tiny_closes(spark).collect()
        expected = []
        for stage, balances in enumerate((ORIGINAL, ORIGINAL, REVISED), start=1):
            for day, pair in balances.items():
                for index, site in enumerate(("A", "B")):
                    prior = balances.get(day - 1, (0, 0))[index]
                    expected.append((stage, "SKU-1", date(2026, 1, day), site,
                                     pair[index] - prior, pair[index]))
        self.assertEqual([tuple(row) for row in rows], expected)
        print(f"PASS Spark {spark.version} {spark.sparkContext.master} rows={len(rows)}")
        for stage, label in enumerate(("base", "replay", "late"), start=1):
            closes = [r.closing for r in rows if r.checkpoint == stage]
            print(f"{label} A,B day1={tuple(closes[:2])} day2={tuple(closes[2:])}")
