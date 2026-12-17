"""Independent two-day pencil-and-paper check. No pipeline or Spark imports."""

import unittest
from typing import NamedTuple


class Entry(NamedTuple):
    event_id: str
    day: int
    legs: tuple[tuple[str, int], ...]


TRANSFER = Entry("T1", 1, (("A", -2), ("B", 2)))
BASE = (
    Entry("R1", 1, (("A", 10),)),
    Entry("S1", 1, (("A", -3),)),
    TRANSFER,
    Entry("C1", 2, (("B", 1),)),
)
LATE = Entry("S2", 1, (("A", -1),))
# Tuples are (A, B), indexed by event day. These answers are hand-calculated.
ORIGINAL = {1: (5, 2), 2: (5, 3)}
REVISED = {1: (4, 2), 2: (4, 3)}


def close(entries):
    """Recount the tiny ledger through each cutoff, regardless of arrival order."""
    unique = {}
    for entry in entries:
        if unique.setdefault(entry.event_id, entry) != entry:
            raise ValueError("conflicting fixture ID")
    return {
        day: tuple(
            sum(
                delta
                for entry in unique.values() if entry.day <= day
                for site, delta in entry.legs if site == warehouse
            )
            for warehouse in ("A", "B")
        )
        for day in (1, 2)
    }


class InventoryAcceptance(unittest.TestCase):
    def test_daily_close_and_carry_forward(self):
        self.assertEqual(close(BASE), ORIGINAL)

    def test_transfer_conserves_units(self):
        self.assertEqual(close([TRANSFER]), {1: (-2, 2), 2: (-2, 2)})
        self.assertEqual([sum(pair) for pair in close(BASE).values()], [7, 8])

    def test_transfer_replay(self):
        self.assertEqual(close((*BASE, TRANSFER)), ORIGINAL)

    def test_late_sale_after_replay(self):
        self.assertEqual(close((*BASE, TRANSFER, LATE)), REVISED)

    def test_changed_payload_is_not_a_replay(self):
        with self.assertRaisesRegex(ValueError, "conflicting fixture ID"):
            close((*BASE, Entry("T1", 1, (("A", -3), ("B", 3)))))


if __name__ == "__main__":
    unittest.main()
