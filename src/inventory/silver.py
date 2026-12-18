"""Build a checked local Silver snapshot from a single immutable Bronze delivery."""

from contextlib import contextmanager
from dataclasses import dataclass
from functools import reduce
import json
from operator import or_
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F

from inventory.bronze import decode_table, read_envelopes
from inventory.manifest import table_counts
from inventory.movements import movement_legs, validate_legs
from inventory.profiles import available, plan
from inventory.quality import KEYS, PAYLOAD, classify, reconcile


def event_rows(records):
    """Preserve the envelope key even when business fields cannot be converted."""
    events = (records.where("source_table = 'events'")
              .withColumn("_json", F.try_parse_json("raw_json")))
    # Spark's ordinary STRING projection can turn a numeric ID into plausible text.
    # Check the original JSON token type first. JSON null is handled by business rules.
    fields, errors = {}, []
    for name in ("event_id", "ingested_at", *PAYLOAD):
        path = f"$.{name}"
        expected = "BIGINT" if name == "quantity" else "STRING"
        token = F.schema_of_variant(F.variant_get("_json", path, "variant"))
        errors.append(~F.coalesce(token.isin(expected, "VOID"), F.lit(False)))
        fields[name] = F.try_variant_get("_json", path, expected)
    return (events.withColumns({**fields, "type_error": reduce(or_, errors)})
            .drop("_json"))


@dataclass(frozen=True)
class Silver:
    bronze: Path
    decisions: DataFrame
    legs: DataFrame
    policies: DataFrame
    report: dict

    @property
    def quarantine(self):
        return self.decisions.where("status = 'quarantined'")


@contextmanager
def silver_snapshot(spark, bronze: Path, *, batches=None, allow_scale=False):
    """Use all selected occurrences together. Release temporary Spark storage on exit."""
    if (spark.sparkContext.master not in {"local[1]", "local[2]"}
            or spark.conf.get("spark.sql.session.timeZone") != "UTC"
            or spark.conf.get("spark.sql.ansi.enabled") != "true"):
        raise RuntimeError("Silver needs bounded local Spark, UTC and ANSI checks")
    audit, envelopes = read_envelopes(spark, bronze)
    name, _, seed = audit["delivery"].partition("-")
    profile = plan(name, int(seed or 0), available(Path.cwd()), allow_scale=allow_scale)
    if audit["rows"] != table_counts(profile) or sum(audit["batches"].values()) != profile.rows:
        raise ValueError("Inconsistent Bronze counts")
    selected = sorted(audit["batches"]) if batches is None else list(batches)
    if (not selected or len(selected) != len(set(selected))
            or not set(selected).issubset(audit["batches"])):
        raise ValueError("Select distinct, known batches from one Bronze delivery")
    expected = sum(audit["batches"][b] for b in selected)
    tables = {key: decode_table(envelopes, key) for key in KEYS}
    events = event_rows(envelopes.where(F.col("batch_id").isin(selected)))
    decisions = classify(events, tables).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        report = reconcile(decisions, expected)
        legs = movement_legs(decisions).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            report["legs"] = validate_legs(decisions, legs, report)
            report.update(delivery=audit["delivery"], batches=sorted(selected),
                          source_digests={k: v for k, v in audit["digests"].items()
                                          if k in KEYS or k in selected})
            yield Silver(bronze.resolve(), decisions, legs, tables["policies"], report)
        finally:
            legs.unpersist()
    finally:
        decisions.unpersist()


def _write_checked(frame, path, *, by_status=False):
    uri = path.resolve().as_uri()
    writer = frame.write.mode("errorifexists")
    if by_status:
        writer = writer.partitionBy("status")
    writer.parquet(uri)
    actual = frame.sparkSession.read.parquet(uri).select(*frame.columns)
    if (frame.dtypes != actual.dtypes or frame.exceptAll(actual).take(1)
            or actual.exceptAll(frame).take(1)):
        raise ValueError(f"Staged {path.name} disagrees with Silver")


def export_silver(snapshot: Silver, output: Path):
    """Publish all decisions, postings, policies and metrics together to a new path."""
    if output.absolute() != output.resolve() or output.resolve().is_relative_to(snapshot.bronze):
        raise ValueError("Use an independent direct local output path")
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".silver-") as temp:
        stage = Path(temp) / "snapshot"
        stage.mkdir()
        _write_checked(snapshot.decisions, stage / "decisions", by_status=True)
        _write_checked(snapshot.legs, stage / "legs")
        _write_checked(snapshot.policies, stage / "policies")
        (stage / "_QUALITY.json").write_text(
            json.dumps(snapshot.report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        if output.exists() or output.is_symlink():
            raise FileExistsError(output)
        stage.rename(output)
