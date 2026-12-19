"""Incremental event decisions and daily inventory inside a fixed reporting window."""

from contextlib import ExitStack
from datetime import date
import hashlib
import json
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import DataType

from inventory.bronze import ENVELOPE, decode_table, read_envelopes
from inventory.gold import MAX_DAYS, PAIR, daily_inventory
from inventory.gold_checks import reconcile_daily
from inventory.manifest import table_counts
from inventory.movements import movement_legs, validate_legs
from inventory.profiles import available, plan
from inventory.quality import KEYS, classify, reconcile, validate_dimensions
from inventory.reporting import gold_snapshot
from inventory.silver import event_rows, silver_snapshot
from inventory.storage import write_checked
from inventory.versions import current, publish

TABLES = ("decisions", "legs", "daily")


def read_version(spark, version, table):
    """Read one relation from an already verified version, pinned for this reader."""
    if table not in TABLES:
        raise ValueError("Unknown state table")
    return spark.read.parquet((version.path / table).as_uri())


def _pin(stack, frame):
    frame.persist(StorageLevel.MEMORY_AND_DISK)
    stack.callback(frame.unpersist)
    return frame


def _identity(audit):
    # A state directory is bound to one immutable Bronze landing, including lineage.
    raw = json.dumps(audit, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def _revision(records, batch, tables, old):
    """Revisit every occurrence of touched IDs, including old duplicates and conflicts."""
    incoming = event_rows(records.where(F.col("batch_id") == batch))
    if old is None:
        return classify(incoming, tables)
    touched = incoming.select("event_id").distinct()
    untouched = old.join(touched, "event_id", "left_anti")
    matching = old.join(touched, "event_id", "left_semi")
    # Start from the original text again. Previous timestamps are already typed.
    raw = matching.select(*DataType.fromDDL(ENVELOPE).fieldNames())
    revised = classify(incoming.unionByName(event_rows(raw)), tables)
    # A USING join puts event_id first. Preserve the classifier's canonical order
    # because exceptAll compares by column position, even for matching field names.
    return revised.unionByName(untouched)


def _revise_daily(old, prior_legs, legs, policies, start, end, interval):
    if old is None:
        return daily_inventory(legs, policies, start, end), [start, end]
    if interval:
        left, right = interval
        retained = old.where(~F.col("event_date").between(left, right))
        rebuilt = daily_inventory(legs, policies, left, right)
        return retained.unionByName(rebuilt), [left, right]

    # Removals matter too. A newly conflicting ID can retract a previously valid leg.
    removed = prior_legs.exceptAll(legs)
    added = legs.exceptAll(prior_legs)
    changes = removed.unionByName(added).where(F.col("event_date") <= end)
    earliest = changes.agg(F.min("event_date")).first()[0]
    if earliest is None:
        return old, []
    left = max(start, earliest)
    pairs = changes.select(*PAIR).distinct()
    affected = policies.join(pairs, PAIR, "left_semi")
    history = legs.join(pairs, PAIR, "left_semi")
    # Prior Silver postings supply the opening even for changes before the window.
    revised = daily_inventory(history, affected, left, end)
    retained = old.where(F.col("event_date") < left).unionByName(
        old.where(F.col("event_date") >= left).join(pairs, PAIR, "left_anti"))
    return retained.unionByName(revised), [left, end]


def _window(start, end):
    if (type(start) is not date or type(end) is not date
            or not 1 <= (end - start).days + 1 <= MAX_DAYS):
        raise ValueError("Expected an ordered, bounded reporting window")
    return [start.isoformat(), end.isoformat()]


def update(spark, bronze: Path, root: Path, start: date, end: date, *,
           batch=None, backfill=None, allow_scale=False):
    """Apply one batch or refresh an inclusive interval. Return the visible Version."""
    window = _window(start, end)
    if (batch is None) == (backfill is None):
        raise ValueError("Choose one batch or one backfill")
    if backfill is not None:
        _window(*backfill)
        if not start <= backfill[0] <= backfill[1] <= end:
            raise ValueError("Backfill outside reporting window")
    if (root.resolve().is_relative_to(bronze.resolve())
            or bronze.resolve().is_relative_to(root.resolve())):
        raise ValueError("Keep Bronze and state directories separate")
    if (spark.sparkContext.master not in {"local[1]", "local[2]"}
            or spark.conf.get("spark.sql.session.timeZone") != "UTC"
            or spark.conf.get("spark.sql.ansi.enabled") != "true"):
        raise RuntimeError("Use bounded local Spark, UTC and ANSI arithmetic")

    def prepare(previous, stage):
        audit, records = read_envelopes(spark, bronze)
        name, _, seed = audit["delivery"].partition("-")
        profile = plan(name, int(seed or 0), available(root), allow_scale=allow_scale)
        if audit["rows"] != table_counts(profile) or sum(audit["batches"].values()) != profile.rows:
            raise ValueError("Inconsistent Bronze counts")
        source = _identity(audit)
        ledger = {}
        if previous:
            prior = previous.metadata
            if prior["source"] != source or prior["window"] != window:
                raise ValueError("Bronze identity or reporting window changed")
            ledger = dict(prior["ledger"])
        if batch is not None:
            if batch not in audit["batches"]:
                raise ValueError("Unknown batch")
            if batch in ledger:
                return None
            ledger[batch] = audit["digests"][batch]
            operation = {"batch": batch}
        else:
            if not previous:
                raise ValueError("No history for a backfill")
            operation = {"backfill": _window(*backfill)}
            if operation == previous.metadata["operation"]:
                return None

        tables = {k: decode_table(records, k) for k in KEYS}
        old = {k: read_version(spark, previous, k) if previous else None for k in TABLES}
        expected = sum(audit["batches"][b] for b in ledger)
        with ExitStack() as stack:
            if batch is not None:
                decisions = _revision(records, batch, tables, old["decisions"])
            else:
                validate_dimensions(tables)
                decisions = old["decisions"]
            decisions = _pin(stack, decisions)
            quality = reconcile(decisions, expected)
            legs = _pin(stack, movement_legs(decisions))
            quality["legs"] = validate_legs(decisions, legs, quality)
            daily, span = _revise_daily(old["daily"], old["legs"], legs, tables["policies"],
                                        start, end, backfill)
            daily = _pin(stack, daily)
            metrics = reconcile_daily(daily, legs, tables["policies"], start, end)
            for key, frame in zip(TABLES, (decisions, legs, daily), strict=True):
                write_checked(frame, stage / key)
            return {"delivery": audit["delivery"], "source": source, "ledger": ledger,
                    "window": window, "operation": operation,
                    "recomputed": [d.isoformat() for d in span],
                    "quality": quality, "daily": metrics}

    return publish(root, prepare)


def verify_rebuild(spark, bronze: Path, root: Path, *, allow_scale=False):
    """Require exact types, multiplicities, decisions, postings, daily rows and metrics."""
    version = current(root)
    if version is None:
        raise ValueError("No current version")
    state = version.metadata
    audit, _ = read_envelopes(spark, bronze)
    if _identity(audit) != state["source"]:
        raise ValueError("Bronze identity changed")
    start, end = map(date.fromisoformat, state["window"])
    with silver_snapshot(spark, bronze, batches=list(state["ledger"]),
                         allow_scale=allow_scale) as silver:
        with gold_snapshot(silver, start, end) as gold:
            for key, full in zip(TABLES, (silver.decisions, silver.legs, gold.daily), strict=True):
                actual = read_version(spark, version, key)
                if actual.dtypes != full.dtypes:
                    raise ValueError(f"{key} schema differs from full history")
                if actual.exceptAll(full).take(1) or full.exceptAll(actual).take(1):
                    raise ValueError(f"{key} rows differ from full history")
            if (state["daily"] != gold.report["daily"]
                    or any(silver.report[k] != v for k, v in state["quality"].items())):
                raise ValueError("Rebuilt metrics differ")
    return version
