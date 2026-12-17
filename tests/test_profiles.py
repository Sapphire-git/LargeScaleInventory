from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from inventory.profiles import GIB, PROFILES, Resources, plan

ROOM = Resources(2, 6 * GIB, 10 * GIB)


class PlanTests(unittest.TestCase):
    def test_sizes_and_explicit_consent(self):
        for name, rows in [("tiny", 6), ("small", 10_000), ("medium", 100_000),
                           ("million", 1_000_000), ("large", 2_000_000)]:
            with self.subTest(name=name):
                if rows >= 1_000_000:
                    for consent in (False, 1, "yes"):
                        with self.assertRaises(ValueError):
                            plan(name, 42, ROOM, allow_scale=consent)
                p = plan(name, 42, ROOM, allow_scale=rows >= 1_000_000)
                self.assertEqual(p.rows, rows)
                self.assertLessEqual(p.sites, 8)
                self.assertLessEqual(p.products * p.sites, 16_000)

    def test_bad_seed_or_profile(self):
        for seed in (-1, True, 2**31, 0.5, "42"):
            with self.assertRaises(ValueError):
                plan("tiny", seed, ROOM)
        with self.assertRaises(ValueError):
            plan("unbounded", 42, ROOM)

    def test_capacity_boundaries(self):
        for name, p in PROFILES.items():
            ram, disk = p.ram_gib * GIB, 2 * GIB + p.rows * 1024
            self.assertEqual(plan(name, 0, Resources(1, ram, disk), allow_scale=True), p)
            for bad in (Resources(0, ram, disk), Resources(1, ram - 1, disk),
                        Resources(1, ram, disk - 1)):
                with self.assertRaises(RuntimeError):
                    plan(name, 0, bad, allow_scale=True)
