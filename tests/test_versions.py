"""Exercise local publication independently of PySpark."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from inventory.versions import current, publish, rollback


def save(previous, stage):
    count = 1 if previous is None else previous.metadata["count"] + 1
    (stage / "example").write_text(str(count))
    return {"count": count}


class VersionTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve() / "state"

    def test_replay_and_guarded_rollback(self):
        self.assertIsNone(current(self.root))
        first = publish(self.root, save)
        with self.assertRaisesRegex(ValueError, "No parent"):
            rollback(self.root, first.id)
        second = publish(self.root, save)
        self.assertEqual(publish(self.root, lambda *_: None), second)
        self.assertEqual(rollback(self.root, second.id), first)
        self.assertEqual(current(self.root), first)
        with self.assertRaisesRegex(ValueError, "changed"):
            rollback(self.root, second.id)
        self.assertTrue(second.path.is_dir())

    def test_interruption_before_pointer_then_retry(self):
        first = publish(self.root, save)
        with patch("inventory.versions.os.replace", side_effect=OSError("power cut")):
            with self.assertRaisesRegex(OSError, "power cut"):
                publish(self.root, save)
        self.assertEqual(current(self.root), first)
        self.assertEqual(publish(self.root, save).metadata["count"], 2)
        self.assertFalse(list(self.root.glob(".stage-*")))
        self.assertFalse(list(self.root.glob(".pointer-*")))

    def test_writer_exclusion_and_stage_cleanup(self):
        def interrupted(previous, stage):
            (stage / "partial").write_text("unfinished")
            with self.assertRaisesRegex(RuntimeError, "Writer active"):
                publish(self.root, save)
            raise OSError("disk full")
        with self.assertRaisesRegex(OSError, "disk full"):
            publish(self.root, interrupted)
        self.assertIsNone(current(self.root))
        self.assertFalse(list(self.root.glob(".stage-*")))
        self.assertEqual(publish(self.root, save).metadata["count"], 1)

    def test_damaged_parent_cannot_become_current(self):
        first = publish(self.root, save)
        second = publish(self.root, save)
        (first.path / "example").write_text("changed")
        with self.assertRaisesRegex(ValueError, "verification"):
            rollback(self.root, second.id)
        self.assertEqual(current(self.root), second)

    def test_damaged_manifest_or_unsafe_pointer_stops_reads(self):
        first = publish(self.root, save)
        (first.path / "_STATE.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "manifest"):
            current(self.root)
        (self.root / "CURRENT.json").write_text(json.dumps({"id": "../bad", "digest": ""}))
        with self.assertRaisesRegex(ValueError, "reference"):
            current(self.root)
