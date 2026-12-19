"""Read back a checked export and compare all three Gold analyst queries."""

from datetime import date
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.bronze import ingest
from inventory.delivery import write_delivery
from inventory.reporting import export_gold, gold_snapshot
from inventory.runtime import local_session
from inventory.silver import silver_snapshot


class ReportingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        temp = TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.root = Path(temp.name)
        ingest(cls.spark, write_delivery(cls.spark, cls.root), cls.root / "bronze")

    def test_gold_queries_and_publication(self):
        first, last = date(2026, 1, 1), date(2026, 1, 2)
        target = self.root / "gold"
        with silver_snapshot(self.spark, self.root / "bronze/tiny") as silver:
            with gold_snapshot(silver, first, last) as gold:
                views = gold.analyses(last)
                sites = views["warehouse_snapshot"].collect()
                self.assertEqual([(r.warehouse_id, r.on_hand_units, r.reorder_units)
                                  for r in sites], [("A", 4, 0), ("B", 3, 5)])
                self.assertEqual([(r.warehouse_id, r.closing, r.reorder_units)
                                  for r in views["replenishment"].collect()], [("B", 3, 5)])
                self.assertEqual([(r.opening_units, r.net_change, r.closing_units, r.transfer_net)
                                  for r in views["inventory_trend"].collect()],
                                 [(0, 6, 6, 0), (6, 1, 7, 0)])
                with self.assertRaises(ValueError):
                    gold.analyses(date(2026, 1, 3))
                with self.assertRaises(ValueError):
                    export_gold(gold, silver.bronze / "bad")
                with patch.object(Path, "rename", side_effect=OSError("interrupted")):
                    with self.assertRaisesRegex(OSError, "interrupted"):
                        export_gold(gold, target)
                self.assertFalse(target.exists())
                self.assertFalse(list(self.root.glob(".gold-*")))
                export_gold(gold, target)
                with self.assertRaises(FileExistsError):
                    export_gold(gold, target)
            self.assertFalse(gold.daily.is_cached)
        self.assertEqual(json.loads((target / "_BALANCES.json").read_text()), gold.report)
        saved = self.spark.read.parquet((target / "daily").as_uri())
        self.assertEqual(saved.count(), 4)
        self.assertEqual(saved.where("event_date = '2026-01-02'").groupBy()
                         .sum("closing").first()[0], 7)
