"""Translate generated inputs into manually specified entries for comparison."""

from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from inventory.tiny import tiny_batches
from test_acceptance import BASE, Entry, LATE, ORIGINAL, REVISED, TRANSFER, close


def as_entry(event):
    day = datetime.fromisoformat(event.event_ts).day
    amount = event.quantity
    if event.kind == "transfer":
        legs = ((event.warehouse_id, -amount), (event.destination_id, amount))
    else:
        sign = {"receipt": 1, "sale": -1, "return": 1}[event.kind]
        legs = ((event.warehouse_id, sign * amount),)
    return Entry(event.event_id, day, legs)


class TinyTests(unittest.TestCase):
    def test_repeatability_and_keys(self):
        batches = tiny_batches()
        self.assertEqual(batches, tiny_batches())
        self.assertEqual([b.batch_id for b in batches],
                         ["tiny-base", "tiny-replay", "tiny-late"])
        events = [event for batch in batches for event in batch.events]
        self.assertEqual({event.sku for event in events}, {"SKU-1"})
        self.assertEqual(len({event.event_id for event in events}), 5)
        self.assertTrue(all(event.quantity > 0 for event in events))
        self.assertEqual([e.channel for e in events if e.kind == "sale"],
                         ["web", "store"])

    def test_utc_and_arrival_order(self):
        arrivals = []
        for batch in tiny_batches():
            for event in batch.events:
                when = datetime.fromisoformat(event.event_ts)
                arrived = datetime.fromisoformat(event.ingested_at)
                self.assertEqual(when.utcoffset(), timedelta(0))
                self.assertEqual(arrived.utcoffset(), timedelta(0))
                self.assertLessEqual(when, arrived)
                arrivals.append(arrived)
        self.assertEqual(arrivals, sorted(arrivals))
        self.assertEqual(arrivals[-1].date().isoformat(), "2026-01-03")

    def test_replay_changes_only_arrival(self):
        base, replay, _ = tiny_batches()
        first = base.events[2]
        again, = replay.events
        self.assertGreater(again.ingested_at, first.ingested_at)
        self.assertEqual(again, replace(first, ingested_at=again.ingested_at))

    def test_checkpoints_match_independent_ledger(self):
        ledger = []
        expected = [(BASE, ORIGINAL), ((TRANSFER,), ORIGINAL), ((LATE,), REVISED)]
        for batch, (entries, balances) in zip(tiny_batches(), expected, strict=True):
            with self.subTest(batch=batch.batch_id):
                actual = tuple(map(as_entry, batch.events))
                self.assertEqual(actual, entries)
                ledger.extend(actual)
                self.assertEqual(close(ledger), balances)
