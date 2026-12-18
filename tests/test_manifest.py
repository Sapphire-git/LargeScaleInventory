import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from inventory.manifest import inspect_delivery
from inventory.profiles import GIB, Resources


class DeliveryBoundary(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "input"
        self.marker = self.source / "_READY.json"
        self.meta = {"version": 1, "profile": "tiny", "seed": None,
                     "rows": {"products": 1, "categories": 1, "suppliers": 1,
                              "warehouses": 2, "policies": 2, "events": 6}}
        for name in self.meta["rows"]:
            folder = self.source / name
            folder.mkdir(parents=True)
            (folder / "part-0.json").touch()
        self.marker.write_text(json.dumps(self.meta))
        self.enterContext(patch("inventory.manifest.available",
                                return_value=Resources(2, 6 * GIB, 9 * GIB)))

    def test_expected_batch_population(self):
        delivery = inspect_delivery(self.source, self.root)
        self.assertEqual(delivery.batches, {"tiny-base": 4, "tiny-replay": 1, "tiny-late": 1})
        self.assertEqual(delivery.key, "tiny")

    def test_reject_bad_contract_before_reading_rows(self):
        for change in ({"version": True}, {"version": 2}, {"seed": 9},
                       {"profile": "../outside"}, {"rows": {"events": 6}},
                       {"profile": "large", "seed": 22}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.marker.write_text(json.dumps({**self.meta, **change}))
                inspect_delivery(self.source, self.root)

    def test_reject_incomplete_delivery(self):
        self.marker.unlink()
        with self.assertRaisesRegex(ValueError, "_READY"):
            inspect_delivery(self.source, self.root)

    def test_missing_parts_and_surplus_files(self):
        folder = self.source / "events"
        (folder / "partial.tmp").touch()
        with self.assertRaisesRegex(ValueError, "Unexpected file"):
            inspect_delivery(self.source, self.root)
        (folder / "partial.tmp").unlink()
        (folder / "part-0.json").unlink()
        with self.assertRaisesRegex(ValueError, "Missing JSON"):
            inspect_delivery(self.source, self.root)
