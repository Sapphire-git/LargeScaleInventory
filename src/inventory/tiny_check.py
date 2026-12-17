"""Bounded SQL demonstration for a known-valid fixture, independent of the ledger."""

from pathlib import Path

from inventory.generator import source_frames

QUERY = Path(__file__).resolve().parents[2] / "sql" / "tiny_checkpoints.sql"


def tiny_closes(spark):
    """Return daily changes and closes for all three tiny source prefixes."""
    frames = source_frames(spark, "tiny")
    return spark.sql(QUERY.read_text(encoding="utf-8"),
                     events=frames["events"], policies=frames["policies"])
