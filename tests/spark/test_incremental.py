"""Run real Bronze, incremental decisions, history, backfill and rollback on local Spark."""

from datetime import date
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests")]
from test_acceptance import ORIGINAL, REVISED
from inventory.bronze import ingest
from inventory.delivery import write_delivery
from inventory.incremental import read_version, update, verify_rebuild
from inventory.runtime import local_session
from inventory.versions import current, rollback

START, END = date(2026, 1, 1), date(2026, 1, 2)


class IncrementalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.addClassCleanup(cls.spark.stop)
        temp = TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.home = Path(temp.name).resolve()
        cls.source = write_delivery(cls.spark, cls.home)
        ingest(cls.spark, cls.source, cls.home / "bronze")
        cls.bronze = cls.home / "bronze/tiny"

    def assert_history(self, version, expected):
        fact = read_version(self.spark, version, "daily")
        rows = fact.orderBy("event_date", "warehouse_id").collect()
        self.assertEqual([(r.event_date.day, r.warehouse_id, r.closing) for r in rows],
                         [(day, site, units) for day, pair in expected.items()
                          for site, units in zip("AB", pair)])

    def test_real_checkpoints_interruption_backfill_and_rollback(self):
        state = self.home / "live"
        args = self.spark, self.bronze, state
        base = update(*args, START, END, batch="tiny-base")
        self.assert_history(base, ORIGINAL)
        self.assertEqual(verify_rebuild(*args), base)
        replay = update(*args, START, END, batch="tiny-replay")
        self.assert_history(replay, ORIGINAL)
        self.assertEqual(replay.metadata["recomputed"], [])
        self.assertEqual(replay.metadata["quality"]["duplicate"], 1)
        self.assertEqual(verify_rebuild(*args), replay)
        before = (state / "CURRENT.json").read_bytes()
        self.assertEqual(update(*args, START, END, batch="tiny-base"), replay)
        self.assertEqual((state / "CURRENT.json").read_bytes(), before)
        with patch("inventory.versions._activate", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                update(*args, START, END, batch="tiny-late")
        self.assertEqual(current(state), replay)
        self.assert_history(current(state), ORIGINAL)
        late = update(*args, START, END, batch="tiny-late")
        self.assertEqual(late.metadata["recomputed"], ["2026-01-01", "2026-01-02"])
        self.assertEqual(late.metadata["quality"]["accepted"], 5)
        self.assertEqual(late.metadata["quality"]["legs"], 6)
        self.assert_history(late, REVISED)
        self.assertEqual(verify_rebuild(*args), late)
        self.assertEqual(update(*args, START, END, batch="tiny-late"), late)
        filled = update(*args, START, END, backfill=(END, END))
        self.assertEqual(filled.metadata["recomputed"], ["2026-01-02"] * 2)
        self.assertEqual(filled.metadata["ledger"], late.metadata["ledger"])
        self.assert_history(filled, REVISED)
        self.assertEqual(verify_rebuild(*args), filled)
        self.assertEqual(update(*args, START, END, backfill=(END, END)), filled)
        self.assertEqual(rollback(state, filled.id), late)
        self.assertEqual(rollback(state, late.id), replay)
        self.assert_history(current(state), ORIGINAL)
        self.assertEqual(verify_rebuild(*args), replay)
        self.assert_history(filled, REVISED)

    def test_conflict_removes_both_old_transfer_legs(self):
        # Build a separate source before ingestion. The third arrival changes T1.
        folder = self.home / "alternate"
        folder.mkdir()
        source = write_delivery(self.spark, folder)
        for part in (source / "events").glob("part-*.json"):
            rows = [json.loads(line) for line in part.read_text().splitlines()]
            for row in rows:
                if row["batch_id"] == "tiny-late":
                    row.update(event_id="T1", kind="transfer", quantity=3, channel=None,
                               destination_id="B", event_ts="2026-01-01T12:00:00Z")
            part.write_text("".join(json.dumps(row) + "\n" for row in rows))
            # Rewritten source files no longer carry the original Hadoop checksums.
            (part.parent / ("." + part.name + ".crc")).unlink(missing_ok=True)
        ingest(self.spark, source, folder / "bronze")
        args = self.spark, folder / "bronze/tiny", folder / "state"
        for batch in ("tiny-base", "tiny-replay", "tiny-late"):
            revision = update(*args, START, END, batch=batch)
        self.assert_history(revision, {1: (7, 0), 2: (7, 1)})
        self.assertEqual(revision.metadata["quality"]["reasons"], {"conflicting_id": 3})
        self.assertEqual(verify_rebuild(*args), revision)
        with self.assertRaisesRegex(ValueError, "identity"):
            update(self.spark, self.bronze, args[2], START, END, batch="tiny-base")

    def test_invalid_requests_do_not_publish(self):
        state = self.home / "invalid"
        args = self.spark, self.bronze, state
        with self.assertRaisesRegex(ValueError, "separate"):
            update(self.spark, self.bronze, self.bronze / "nested", START, END, batch="tiny-base")
        with self.assertRaisesRegex(ValueError, "Unknown batch"):
            update(*args, START, END, batch="unknown")
        with self.assertRaisesRegex(ValueError, "No history"):
            update(*args, START, END, backfill=(START, END))
        with self.assertRaisesRegex(ValueError, "outside"):
            update(*args, START, END, backfill=(END, date(2026, 1, 3)))
        self.assertIsNone(current(state))

    def test_pre_window_correction_changes_opening_without_new_daily_activity(self):
        args = self.spark, self.bronze, self.home / "day-two"
        base = update(*args, END, END, batch="tiny-base")
        corrected = update(*args, END, END, batch="tiny-late")
        self.assert_history(base, {2: (5, 3)})
        self.assert_history(corrected, {2: (4, 3)})
        site = read_version(self.spark, corrected, "daily").where("warehouse_id = 'A'").first()
        self.assertEqual((site.opening, site.movement_count, site.net_change), (4, 0, 0))
        self.assertEqual(corrected.metadata["recomputed"], ["2026-01-02"] * 2)
        with self.assertRaisesRegex(ValueError, "window changed"):
            update(*args, START, END, batch="tiny-base")
        self.assertEqual(verify_rebuild(*args), corrected)
