"""Run explicitly with python -m unittest discover -s tests/spark -v."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.catalog import dimensions
from inventory.runtime import local_session


class CatalogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)

    def test_tiny_matches_hand_policies(self):
        tables = dimensions(self.spark)
        self.assertEqual(sorted(map(tuple, tables["policies"].collect())), [
            ("SKU-1", "A", 3, 8, 12), ("SKU-1", "B", 3, 8, 12),
        ])

    def test_small_keys_and_references(self):
        t = dimensions(self.spark, "small")
        keys = [("categories", "category_id", 8), ("suppliers", "supplier_id", 12),
                ("warehouses", "warehouse_id", 4), ("products", "sku", 40)]
        for table, key, count in keys:
            stats = t[table].selectExpr("count(*)", f"count(distinct {key})").first()
            self.assertEqual(tuple(stats), (count, count))
        enriched = (t["products"].join(t["categories"], "category_id")
                    .join(t["suppliers"], "supplier_id"))
        self.assertEqual(enriched.count(), 40)
        p = t["policies"]
        self.assertEqual(p.select("sku", "warehouse_id").distinct().count(), 160)
        self.assertEqual(p.where("0 <= reorder_point AND reorder_point < target_stock "
                                 "AND target_stock <= max_stock").count(), 160)
