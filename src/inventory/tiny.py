"""The fixed two-day teaching scenario. Larger profiles require Spark."""

from dataclasses import dataclass, replace
from datetime import datetime, timezone


@dataclass(frozen=True)
class Event:
    event_id: str
    kind: str
    warehouse_id: str
    quantity: int
    event_ts: str
    ingested_at: str
    destination_id: str | None = None
    channel: str | None = None
    sku: str = "SKU-1"


@dataclass(frozen=True)
class Batch:
    batch_id: str
    events: tuple[Event, ...]


def _utc(day: int, hour: int) -> str:
    instant = datetime(2026, 1, day, hour, tzinfo=timezone.utc)
    return instant.isoformat().replace("+00:00", "Z")


def tiny_batches() -> tuple[Batch, ...]:
    """Return deterministic source events in arrival order, without file I/O."""
    transfer = Event("T1", "transfer", "A", 2, _utc(1, 12), _utc(1, 13),
                     destination_id="B")
    return (
        Batch("tiny-base", (
            Event("R1", "receipt", "A", 10, _utc(1, 8), _utc(1, 9)),
            Event("S1", "sale", "A", 3, _utc(1, 10), _utc(1, 11), channel="web"),
            transfer,
            Event("C1", "return", "B", 1, _utc(2, 8), _utc(2, 9)),
        )),
        Batch("tiny-replay", (replace(transfer, ingested_at=_utc(3, 8)),)),
        Batch("tiny-late", (
            Event("S2", "sale", "A", 1, _utc(1, 14), _utc(3, 9), channel="store"),
        )),
    )
