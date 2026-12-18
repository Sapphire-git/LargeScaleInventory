"""Exercise the real JSON, Spark and Parquet boundaries in temporary storage."""

from collections import Counter
import hashlib
import shutil
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from inventory.bronze import ingest, read_table
from inventory.delivery import write_delivery
from inventory.runtime import local_session


class BronzeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        temp = TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.home = Path(temp.name)
        cls.source = write_delivery(cls.spark, cls.home)

    def test_lossless_replay_and_conflict(self):
        root = self.home / "bronze"
        audit = ingest(self.spark, self.source, root)
        self.assertEqual(audit["status"], "published")
        self.assertEqual(audit["batches"], {"tiny-base": 4, "tiny-replay": 1, "tiny-late": 1})
        target = root / "tiny"
        originals = [line for part in (self.source / "events").glob("*.json")
                     for line in part.read_text().splitlines()]
        rows = read_table(self.spark, target, "events").collect()
        self.assertEqual(Counter(r.raw_json for r in rows), Counter(originals))
        self.assertEqual(sorted(r.batch_id for r in rows if r.event_id == "T1"),
                         ["tiny-base", "tiny-replay"])
        self.assertEqual(len({r.loaded_at for r in rows}), 1)
        for r in rows:
            self.assertIn("/events/part-", r.source_path)
            self.assertEqual(r.record_sha256, hashlib.sha256(r.raw_json.encode()).hexdigest())
        for table, count in audit["rows"].items():
            if table != "events":
                self.assertEqual(read_table(self.spark, target, table).count(), count)

        def times():
            return {p: p.stat().st_mtime_ns for p in target.rglob("*")}
        before = times()
        replay = ingest(self.spark, self.source, root)
        self.assertEqual(replay, {**audit, "status": "replayed"})
        self.assertEqual(times(), before)

        # Repack the exact records into a new file in reverse order.
        other = self.repack(list(reversed(originals)), "repacked")
        self.assertEqual(ingest(self.spark, other, root), replay)
        changed = [line.replace('"quantity":10', '"quantity":11') for line in originals]
        self.assertNotEqual(changed, originals)
        with self.assertRaisesRegex(ValueError, "Changed content"):
            ingest(self.spark, self.repack(changed, "changed"), root)
        self.assertEqual(times(), before)

    def repack(self, lines, name):
        other = self.home / name
        shutil.copytree(self.source, other)
        shutil.rmtree(other / "events")
        (other / "events").mkdir()
        (other / "events/part-new.json").write_text("\n".join(lines) + "\n")
        return other

    def test_small_preserves_invalid_business_data(self):
        source = write_delivery(self.spark, self.home, "small")
        root = self.home / "bronze-small"
        audit = ingest(self.spark, source, root)
        self.assertEqual(audit["batches"], {"small-20261217": 10000})
        frame = read_table(self.spark, root / audit["delivery"], "events")
        counts = frame.selectExpr("count(*)", "count(distinct event_id)",
                                  "count_if(sku IS NULL)", "count_if(quantity = 0)").first()
        self.assertEqual(tuple(counts), (10000, 9980, 10, 10))

    def test_bad_occurrence_key(self):
        root = self.home / "bad"
        lines = [line for part in (self.source / "events").glob("*.json")
                 for line in part.read_text().splitlines()]
        duplicate = [line.replace('"row_position":1', '"row_position":0') for line in lines]
        with self.assertRaisesRegex(ValueError, "row positions"):
            ingest(self.spark, self.repack(duplicate, "duplicate"), root)
        self.assertFalse((root / "tiny").exists())

    def test_interrupted_publication_and_storage_damage(self):
        root = self.home / "recovery"
        with patch("inventory.bronze._checksums", side_effect=OSError("simulated interruption")):
            with self.assertRaisesRegex(OSError, "simulated"):
                ingest(self.spark, self.source, root)
        self.assertEqual(list(root.iterdir()), [])
        retry = ingest(self.spark, self.source, root)
        self.assertEqual(retry["status"], "published")
        target = root / "tiny"
        next((target / "records").glob("*.parquet")).write_bytes(b"damaged")
        with self.assertRaisesRegex(ValueError, "integrity"):
            read_table(self.spark, target, "events")
