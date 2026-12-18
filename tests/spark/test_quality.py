"""Hand-authored errors and cross-batch decisions, independent of generator positions."""

from pathlib import Path
import sys
import unittest

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.catalog import dimensions
from inventory.generator import EVENT_SCHEMA, source_frames
from inventory.quality import classify, reconcile, validate_dimensions
from inventory.runtime import local_session


class QualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        cls.tables = dimensions(cls.spark)

    def frame(self, cases):
        rows = []
        for i, changes in enumerate(cases):
            row = dict(batch_id="a", row_position=i, event_id=f"E{i}", kind="receipt",
                       warehouse_id="A", quantity=3, event_ts="2026-01-02T01:00:00Z",
                       ingested_at="2026-01-02T02:00:00Z", destination_id=None,
                       channel=None, sku="SKU-1")
            rows.append({**row, **changes})
        return self.spark.createDataFrame(rows, EVENT_SCHEMA)

    def test_invalid_dimensions_stop_the_snapshot(self):
        t = self.tables
        for name, frame in [
            ("products", t["products"].unionByName(t["products"])),
            ("policies", t["policies"].unionByName(t["policies"].limit(1))),
            ("policies", t["policies"].withColumn("target_stock", F.lit(3))),
            ("policies", t["policies"].withColumn("max_stock", F.lit(None).cast("int"))),
            ("suppliers", t["suppliers"].withColumn("country", F.lit(" "))),
            ("categories", t["categories"].limit(0)),
        ]:
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                validate_dimensions({**t, name: frame})

    def test_orphan_reference(self):
        products = self.tables["products"].withColumn("supplier_id", F.lit("S-99"))
        with self.assertRaisesRegex(ValueError, "products.supplier_id"):
            validate_dimensions({**self.tables, "products": products})

    def test_invalid_events_and_signed_adjustment(self):
        cases = [
            (dict(event_id=None), "missing_event_id"), (dict(sku=" "), "missing_sku"),
            (dict(warehouse_id=None), "missing_warehouse"), (dict(kind="other"), "invalid_kind"),
            (dict(event_ts="2026-02-30T01:00:00Z"), "invalid_timestamp"),
            (dict(ingested_at="2026-01-02T02:00:00"), "invalid_timestamp"),
            (dict(ingested_at="2026-01-02T00:59:59Z"), "future_event"),
            (dict(quantity=None), "invalid_quantity"), (dict(quantity=-1), "invalid_quantity"),
            (dict(kind="adjustment", quantity=-1), None),
            (dict(kind="adjustment", quantity=0), "invalid_quantity"),
            (dict(kind="sale", channel="  "), "missing_channel"),
            (dict(destination_id="B"), "unexpected_destination"),
            (dict(kind="transfer"), "missing_destination"),
            (dict(kind="transfer", destination_id="A"), "self_transfer"),
            (dict(kind="transfer", destination_id="X"), "ineligible_destination"),
            (dict(sku="bad"), "unknown_sku"), (dict(warehouse_id="X"), "unknown_warehouse"),
        ]
        out = classify(self.frame([c for c, _ in cases]), self.tables)
        rows = out.orderBy("row_position").select("status", "reason").collect()
        self.assertEqual([r.reason for r in rows], [reason for _, reason in cases])
        self.assertEqual([r.status for r in rows].count("accepted"), 1)

    def test_policy_eligibility_at_both_ends(self):
        policies = self.tables["policies"].where("warehouse_id = 'A'")
        events = self.frame([dict(warehouse_id="B"), dict(kind="transfer", destination_id="B")])
        out = classify(events, {**self.tables, "policies": policies})
        self.assertEqual({r.reason for r in out.collect()},
                         {"ineligible_origin", "ineligible_destination"})

    def test_conflicts_reclassify_replays_and_invalid_rows_never_win(self):
        cases = [
            dict(event_id="X"), dict(event_id="X", batch_id="b"),
            dict(event_id="X", batch_id="c", quantity=4),
            dict(event_id="Y", batch_id="b"), dict(event_id="Y", batch_id="a"),
            dict(event_id="Y", quantity=0), dict(event_id="Y", batch_id="a"),
            dict(event_id="Z", kind="sale", channel="web"),
            dict(event_id="Z", kind="sale", channel="store"),
            dict(event_id="W", batch_id="a"),
            dict(event_id="W", batch_id="z", ingested_at="2026-01-02T01:59:59Z"),
        ]
        out = classify(self.frame(cases).repartition(3), self.tables)
        observed = [r.reason for r in out.orderBy("row_position").select("reason").collect()]
        self.assertEqual(observed, ["conflicting_id"] * 3 + [
            "identical_replay", None, "invalid_quantity", "identical_replay",
            "conflicting_id", "conflicting_id", "identical_replay", None])

    def test_tiny_reconciles_and_detects_multiplication(self):
        frames = source_frames(self.spark)
        result = classify(frames["events"], frames).cache()
        self.addCleanup(result.unpersist)
        self.assertEqual(reconcile(result, 6), {
            "source": 6, "accepted": 5, "duplicate": 1, "quarantined": 0,
            "reasons": {"identical_replay": 1}, "late_accepted": 1, "transfers": 1})
        with self.assertRaisesRegex(ValueError, "reconciliation"):
            reconcile(result.unionByName(result), 12)
        with self.assertRaisesRegex(ValueError, "reconciliation"):
            reconcile(result, 7)
