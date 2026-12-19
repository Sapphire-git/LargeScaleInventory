"""Validate salted inventory sums and the differential test itself."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.runtime import local_session
from inventory.skew import direct, require_equal, salted, with_salt


class SkewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)

    def test_hot_key_signed_changes_and_transfer(self):
        legs = self.spark.sql("""
            SELECT 'hot' sku, cast(id as string) event_id, 1L delta FROM range(1000)
            UNION ALL SELECT * FROM VALUES
              ('hot','T',-8L), ('hot','T',8L), ('cold','S',-2L), ('hot','S2',-9L)
        """)
        self.assertEqual(with_salt(legs).where("event_id = 'T'").select("salt").distinct().count(), 1)
        baseline, split = direct(legs), salted(legs)
        self.assertEqual(require_equal(baseline, split), 2)
        self.assertEqual(dict(split.collect()), {"hot": 991, "cold": -2})
        self.assertEqual(require_equal(direct(legs.limit(0)), salted(legs.limit(0))), 0)

    def test_equal_totals_and_counts_do_not_prove_equality(self):
        left = self.spark.sql("SELECT * FROM VALUES ('a',1),('b',1) AS t(sku, net)")
        right = self.spark.sql("SELECT * FROM VALUES ('a',1),('a',1) AS t(sku, net)")
        with self.assertRaisesRegex(ValueError, 'rows'):
            require_equal(left, right)
        with self.assertRaisesRegex(ValueError, 'columns'):
            require_equal(left, left.select("net", "sku"))
