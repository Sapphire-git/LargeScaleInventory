"""Exercise synthetic JSON → verified Bronze → Silver in isolated local storage."""

from dataclasses import asdict
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.bronze import ingest
from inventory.catalog import dimensions
from inventory.delivery import write_delivery
from inventory.quality import classify
from inventory.runtime import local_session
from inventory.silver import event_rows, export_silver, silver_snapshot
from inventory.tiny import tiny_batches


class SilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        temp = TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.home = Path(temp.name)
        cls.root = cls.home / "bronze"
        cls.tiny = cls.root / "tiny"
        ingest(cls.spark, write_delivery(cls.spark, cls.home), cls.root)

    def test_tiny_checkpoints_and_lineage(self):
        batches = ["tiny-base", "tiny-replay", "tiny-late"]
        for n, expected in enumerate([(4, 4, 0, 5), (5, 4, 1, 5), (6, 5, 1, 6)], 1):
            with self.subTest(prefix=n), silver_snapshot(
                    self.spark, self.tiny, batches=batches[:n]) as checked:
                report = checked.report
                self.assertEqual(tuple(report[k] for k in
                                       ("source", "accepted", "duplicate", "legs")), expected)
                self.assertEqual(report["quarantined"], 0)
                transfer = checked.legs.where("event_id = 'T1'").select(
                    "warehouse_id", "delta", "batch_id", "row_position")
                self.assertCountEqual(list(map(tuple, transfer.collect())),
                                      [("A", -2, "tiny-base", 2), ("B", 2, "tiny-base", 2)])
                if n == 3:
                    late = checked.legs.where("event_id = 'S2'").first()
                    self.assertEqual((str(late.event_date), late.delta), ("2026-01-01", -1))
                    self.assertEqual(checked.quarantine.count(), 0)
        self.assertFalse(checked.decisions.is_cached)
        self.assertFalse(checked.legs.is_cached)

    def test_reject_bad_batch_selections(self):
        for selection in ([], ["tiny-base", "tiny-base"], ["absent"]):
            with self.subTest(selection=selection), self.assertRaisesRegex(ValueError, "batches"):
                with silver_snapshot(self.spark, self.tiny, batches=selection):
                    self.fail("Invalid batch selection was accepted")

    def test_json_token_types_cannot_silently_change_business_fields(self):
        original = asdict(tiny_batches()[0].events[0])
        changes = [dict(quantity="10"), dict(quantity=1.5), dict(event_id=123),
                   dict(quantity=2**63), dict(channel=["store"]), dict(quantity=None), {}]
        raw = [("events", "test", i, json.dumps({**original, **change}))
               for i, change in enumerate(changes)]
        frame = self.spark.createDataFrame(raw, "source_table string, batch_id string, "
                                           "row_position bigint, raw_json string")
        decisions = classify(event_rows(frame), dimensions(self.spark))
        rows = decisions.orderBy("row_position").select("reason", "raw_json").collect()
        self.assertEqual([r.reason for r in rows], ["invalid_type"] * 5 + ["invalid_quantity", None])
        self.assertEqual([r.raw_json for r in rows], [r[3] for r in raw])

    def test_small_quarantine_and_staged_export(self):
        source = write_delivery(self.spark, self.home, "small")
        audit = ingest(self.spark, source, self.root)
        bronze = self.root / audit["delivery"]
        out = self.home / "result"
        with silver_snapshot(self.spark, bronze) as result:
            report = result.report
            self.assertEqual([report[k] for k in ("source", "accepted", "duplicate",
                                                   "quarantined", "late_accepted")],
                             [10000, 9920, 10, 70, 10])
            self.assertEqual(report["reasons"], {
                "identical_replay": 10, "conflicting_id": 20, "invalid_quantity": 10,
                "missing_sku": 10, "unknown_sku": 10, "unknown_warehouse": 10,
                "self_transfer": 10,
            })
            self.assertEqual(report["legs"], 9920 + report["transfers"])
            transfers = result.legs.where("kind = 'transfer'").groupBy("event_id").agg(
                F.count("*").alias("n"), F.sum("delta").alias("net"),
                F.countDistinct("warehouse_id").alias("sites"))
            self.assertEqual((report["transfers"], report["legs"]), (969, 10889))
            self.assertEqual(transfers.where("n <> 2 OR net <> 0 OR sites <> 2").count(), 0)
            # Interrupt publication after all Parquet checks, before the directory rename.
            with patch.object(Path, "rename", side_effect=OSError("interrupted")):
                with self.assertRaisesRegex(OSError, "interrupted"):
                    export_silver(result, out)
            self.assertFalse(out.exists())
            self.assertFalse(list(self.home.glob(".silver-*")))
            with self.assertRaisesRegex(ValueError, "independent"):
                export_silver(result, bronze / "invalid")
            export_silver(result, out)
            with self.assertRaises(FileExistsError):
                export_silver(result, out)
        self.assertEqual(json.loads((out / "_QUALITY.json").read_text()), report)
        saved = self.spark.read.parquet((out / "decisions").as_uri())
        self.assertEqual(saved.where("status = 'quarantined' AND raw_json IS NOT NULL").count(), 70)
        self.assertEqual(saved.where("status = 'duplicate'").count(), 10)
        self.assertEqual(saved.where("status = 'accepted'").count(), 9920)
