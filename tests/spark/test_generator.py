"""Use counts and set comparisons for generated data. Collect only the tiny case."""

from dataclasses import asdict
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import sys
import unittest

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.delivery import write_delivery
from inventory.generator import EVENT_SCHEMA, source_frames, summary
from inventory.runtime import local_session
from inventory.tiny import tiny_batches


class GeneratorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        cls.frames = source_frames(cls.spark, "small")
        cls.events = cls.frames["events"].cache()
        cls.addClassCleanup(cls.events.unpersist)

    def test_tiny_preserves_every_occurrence(self):
        tiny = source_frames(self.spark)["events"]
        observed = {(r.batch_id, r.row_position): r.asDict() for r in tiny.collect()}
        expected = {(b.batch_id, i): dict(batch_id=b.batch_id, row_position=i, **asdict(e))
                    for b in tiny_batches() for i, e in enumerate(b.events)}
        self.assertEqual(observed, expected)
        self.assertEqual(tiny.count(), 6)
        self.assertEqual(tiny.dtypes, self.events.dtypes)

    def test_seed_and_partition_independence(self):
        again = source_frames(self.spark, "small", partitions=3)["events"]
        self.assertEqual(again.select(F.spark_partition_id()).distinct().count(), 3)
        self.assertLessEqual(self.events.select(F.spark_partition_id()).distinct().count(), 2)
        self.assertEqual(self.events.exceptAll(again).count(), 0)
        self.assertEqual(again.exceptAll(self.events).count(), 0)
        changed = source_frames(self.spark, "small", seed=0)["events"]
        cols = ["row_position", "sku", "kind", "quantity"]
        self.assertGreater(self.events.select(cols).exceptAll(changed.select(cols)).count(), 0)

    def test_counts_timestamps_and_skew(self):
        stats = summary(self.events)
        self.assertEqual(stats.pop("occurrences"), 10_000)
        self.assertTrue(5500 <= stats.pop("hot") <= 6500)
        self.assertEqual(set(stats), {"null_sku", "zero_units", "missing_product",
                                     "missing_site", "self_transfer", "late_arrivals"})
        self.assertEqual(set(stats.values()), {10})
        self.assertEqual(self.events.select("batch_id", "row_position").distinct().count(), 10_000)
        self.assertEqual(self.events.where("""
            to_timestamp(event_ts) > to_timestamp(ingested_at)
            OR event_ts NOT LIKE '2026-01-%Z' OR ingested_at NOT LIKE '2026-01-%Z'
            OR event_ts IS NULL OR ingested_at IS NULL
        """).count(), 0)

    def test_payload_conflicts_and_replays(self):
        business = ["sku", "kind", "warehouse_id", "quantity",
                    "event_ts", "destination_id", "channel"]
        by_id = self.events.groupBy("event_id").agg(
            F.count("*").alias("n"),
            F.countDistinct(F.struct(*business)).alias("versions"),
            F.countDistinct("ingested_at").alias("arrivals"),
        )
        counts = by_id.selectExpr(
            "count_if(n=1)", "count_if(n=2 AND versions=1 AND arrivals=2)",
            "count_if(n=2 AND versions=2 AND arrivals=2)", "count(*)",
        ).first()
        self.assertEqual(tuple(counts), (9960, 10, 10, 9980))

    def test_kinds_and_references(self):
        events = self.events
        self.assertEqual(events.where(
            "kind IN ('receipt','return','transfer','adjustment','sale')"
        ).select("kind").distinct().count(), 5)
        self.assertEqual(events.where("""
            (kind='sale') != (channel IS NOT NULL)
            OR (kind='transfer') != (destination_id IS NOT NULL)
            OR (quantity < 0 AND kind != 'adjustment')
        """).count(), 0)
        policy = self.frames["policies"]
        self.assertEqual(events.join(policy, ["sku", "warehouse_id"], "left_anti").count(), 30)
        targets = events.where("destination_id IS NOT NULL").selectExpr(
            "destination_id AS warehouse_id")
        self.assertEqual(targets.join(self.frames["warehouses"], "warehouse_id",
                                      "left_anti").count(), 0)

    def test_reject_scale_and_non_utc(self):
        for invalid in (0, 65, True):
            with self.assertRaises(ValueError):
                source_frames(self.spark, "small", partitions=invalid)
        for name in ("million", "large"):
            with self.assertRaises(ValueError):
                source_frames(self.spark, name)
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
        try:
            with self.assertRaises(RuntimeError):
                source_frames(self.spark, "small")
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")

    def test_json_delivery_and_no_overwrite(self):
        with TemporaryDirectory() as temp:
            target = write_delivery(self.spark, Path(temp))
            ready = target / "_READY.json"
            meta = json.loads(ready.read_text())
            self.assertEqual(meta["rows"], {"products": 1, "categories": 1, "suppliers": 1,
                                            "warehouses": 2, "policies": 2, "events": 6})
            actual = self.spark.read.schema(EVENT_SCHEMA).json((target / "events").as_uri())
            expected = source_frames(self.spark)["events"]
            self.assertEqual(expected.exceptAll(actual).count(), 0)
            self.assertEqual(actual.exceptAll(expected).count(), 0)
            with self.assertRaises(FileExistsError):
                write_delivery(self.spark, Path(temp))
            self.assertEqual(json.loads(ready.read_text()), meta)

    def test_missing_rows_never_signal_ready(self):
        frames = source_frames(self.spark)
        frames["products"] = frames["products"].limit(0)
        with TemporaryDirectory() as temp, patch(
                "inventory.delivery.source_frames", return_value=frames):
            with self.assertRaisesRegex(RuntimeError, "products"):
                write_delivery(self.spark, Path(temp))
            self.assertFalse((Path(temp) / "tiny" / "_READY.json").exists())
