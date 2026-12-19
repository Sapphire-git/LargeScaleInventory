"""Daily reporting contract, including quiet days and inclusive thresholds."""

from datetime import date
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.catalog import dimensions
from inventory.gold import daily_inventory
from inventory.runtime import local_session


def day(n):
    return date(2026, 1, n)


class DailyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        cls.policies = dimensions(cls.spark)["policies"]
        cls.legs = cls.spark.createDataFrame([
            ("SKU-1", "A", day(1), "receipt", 14),
            ("SKU-1", "A", day(2), "sale", -2),
            ("SKU-1", "A", day(4), "adjustment", -9),
            ("SKU-1", "A", day(5), "sale", -4),
            ("SKU-1", "A", day(6), "return", 1),
            ("SKU-1", "A", day(7), "sale", -1),
            ("SKU-1", "A", day(7), "receipt", 1),
        ], "sku string, warehouse_id string, event_date date, leg string, delta long")

    def test_boundary_flags_and_inactive_site(self):
        frame = daily_inventory(self.legs, self.policies, day(1), day(7))
        rows = frame.orderBy("warehouse_id", "event_date").collect()
        self.assertEqual(len(rows), 14)
        a, b = rows[:7], rows[7:]
        self.assertEqual([r.closing for r in a], [14, 12, 12, 3, -1, 0, 0])
        self.assertEqual([r.opening for r in a], [0, 14, 12, 12, 3, -1, 0])
        self.assertEqual([r.excess_units for r in a], [2, 0, 0, 0, 0, 0, 0])
        self.assertEqual([r.reorder_units for r in a], [0, 0, 0, 5, 9, 8, 8])
        self.assertEqual([r.reorder for r in a], [False]*3 + [True]*4)
        self.assertEqual([r.negative for r in a], [False]*4 + [True, False, False])
        self.assertEqual([r.stockout for r in a], [False]*4 + [True]*3)
        self.assertEqual((a[3].adjustments, a[5].returns), (-9, 1))
        self.assertEqual((a[6].receipts, a[6].sales, a[6].movement_count), (1, 1, 2))
        self.assertTrue(all(r.movement_count == 0 and r.closing == 0 and r.stockout for r in b))

    def test_subrange_includes_prior_stock_without_prior_activity(self):
        frame = daily_inventory(self.legs, self.policies, day(3), day(4))
        a = frame.where("warehouse_id = 'A'").orderBy("event_date").collect()
        self.assertEqual([(r.opening, r.net_change, r.closing, r.movement_count) for r in a],
                         [(12, 0, 12, 0), (12, -9, 3, 1)])
        self.assertEqual(a[0].receipts, 0)

    def test_no_movements(self):
        rows = daily_inventory(self.legs.limit(0), self.policies, day(1), day(1)).collect()
        self.assertEqual([(r.opening, r.closing, r.reorder_units) for r in rows],
                         [(0, 0, 8), (0, 0, 8)])

    def test_grid_limits_and_duplicate_policies(self):
        for first, last in [(day(2), day(1)), (day(1), date(2027, 1, 2))]:
            with self.assertRaisesRegex(ValueError, "days"):
                daily_inventory(self.legs, self.policies, first, last)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            daily_inventory(self.legs, self.policies.union(self.policies), day(1), day(1))
        with patch("inventory.gold.MAX_ROWS", 3), self.assertRaisesRegex(ValueError, "exceeds"):
            daily_inventory(self.legs, self.policies, day(1), day(2))
