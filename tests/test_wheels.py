import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import wheels


class WheelTests(unittest.TestCase):
    def test_prepare_preserves_existing_directory(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(wheels, "pip") as pip:
            with self.assertRaises(FileExistsError):
                wheels.prepare(Path(tmp))
            pip.assert_not_called()

    def test_empty_or_incomplete_set_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            with self.assertRaisesRegex(ValueError, "Missing manifest"):
                wheels.verify(folder)
            with self.assertRaisesRegex(ValueError, "No wheels"):
                wheels.inventory(folder)

    def test_manifest_detects_drift_before_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            first, second = folder / "a.whl", folder / "b.whl"
            first.write_bytes(b"one")
            second.write_bytes(b"two")
            (folder / wheels.MANIFEST).write_text(json.dumps(wheels.inventory(folder)))
            first.write_bytes(b"altered")
            with self.assertRaisesRegex(ValueError, "changed"):
                wheels.verify(folder)
            first.write_bytes(b"one")
            second.unlink()
            with self.assertRaisesRegex(ValueError, "changed"):
                wheels.verify(folder)
