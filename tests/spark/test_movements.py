"""Check stock direction, lineage and deliberately damaged transfer pairs."""

from pathlib import Path
import sys
import unittest

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.movements import movement_legs, validate_legs
from inventory.runtime import local_session


class MovementTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        # Supply decisions directly to isolate the posting rules from classification.
        cls.events = cls.spark.sql("""
            SELECT *, 'SKU-1' AS sku, DATE '2026-01-01' AS event_date,
                   'base' AS batch_id, 'A' AS warehouse_id
            FROM VALUES
              ('R', 0L, 'receipt',    10L, NULL, 'accepted'),
              ('S', 1L, 'sale',        3L, NULL, 'accepted'),
              ('T', 2L, 'transfer',    2L, 'B',  'accepted'),
              ('C', 3L, 'return',      1L, NULL, 'accepted'),
              ('D', 4L, 'adjustment', -4L, NULL, 'accepted'),
              ('E', 5L, 'adjustment',  5L, NULL, 'accepted'),
              ('T', 6L, 'transfer',    2L, 'B',  'duplicate'),
              ('F', 7L, 'transfer',    7L, 'A',  'quarantined')
            AS e(event_id, row_position, kind, quantity, destination_id, status)
        """)
        cls.legs = movement_legs(cls.events)
        cls.counts = {"accepted": 6, "transfers": 1}

    def test_exact_postings(self):
        rows = self.legs.select("event_id", "warehouse_id", "leg", "delta").collect()
        self.assertCountEqual(list(map(tuple, rows)), [
            ("R", "A", "receipt", 10), ("S", "A", "sale", -3),
            ("T", "A", "transfer_out", -2), ("T", "B", "transfer_in", 2),
            ("C", "A", "return", 1), ("D", "A", "adjustment", -4),
            ("E", "A", "adjustment", 5),
        ])
        self.assertEqual(self.legs.schema["delta"].simpleString(), "delta:bigint")
        self.assertEqual(validate_legs(self.events, self.legs, self.counts), 7)

    def test_fail_closed_on_missing_duplicated_and_misdirected_legs(self):
        legs = self.legs
        incoming = F.col("leg") == "transfer_in"
        transfer = F.col("kind") == "transfer"
        for label, damaged in [
            ("one side", legs.where(~incoming)),
            ("both sides", legs.where(~transfer)),
            ("replay", legs.unionByName(legs.where(transfer))),
            ("wrong site", legs.withColumn("warehouse_id", F.lit("A"))),
            ("balanced wrong amounts", legs.withColumn("delta", F.when(
                transfer, 2 * F.col("delta")).otherwise(F.col("delta")))),
            ("wrong source", legs.withColumn("batch_id", F.lit("other"))),
            ("lost sale", legs.where("kind <> 'sale'")),
        ]:
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, "conservation"):
                validate_legs(self.events, damaged, self.counts)

    def test_no_accepted_rows(self):
        rejected = self.events.where("status <> 'accepted'")
        self.assertEqual(validate_legs(rejected, movement_legs(rejected),
                                       {"accepted": 0, "transfers": 0}), 0)
