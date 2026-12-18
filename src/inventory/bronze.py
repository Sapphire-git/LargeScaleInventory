"""Immutable local landing for ready synthetic deliveries. One writer per root."""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import DataType

from inventory.generator import EVENT_SCHEMA
from inventory.manifest import inspect_delivery

SCHEMAS = {
    "products": "sku STRING, product_name STRING, category_id STRING, supplier_id STRING",
    "categories": "category_id STRING, category_name STRING",
    "suppliers": "supplier_id STRING, supplier_name STRING, country STRING",
    "warehouses": "warehouse_id STRING, country STRING, facility_type STRING",
    "policies": ("sku STRING, warehouse_id STRING, reorder_point INT, "
                 "target_stock INT, max_stock INT"),
    "events": EVENT_SCHEMA,
}
ENVELOPE = """
    source_table STRING, source_path STRING, raw_json STRING, batch_id STRING,
    row_position BIGINT, record_sha256 STRING, loaded_at TIMESTAMP
"""


def _source_rows(spark, delivery):
    files = [path.resolve().as_uri() for parts in delivery.files.values() for path in parts]
    lines = spark.read.text(files).select(
        F.input_file_name().alias("source_path"), F.col("value").alias("raw_json"))
    table = F.regexp_extract("source_path", r"/([^/]+)/[^/]+$", 1)
    expected = F.create_map(*[
        expr for name, schema in SCHEMAS.items()
        for expr in (F.lit(name), F.lit(sorted(DataType.fromDDL(schema).fieldNames())))
    ])
    keys = F.array_sort(F.json_object_keys("raw_json"))
    # Validate transport and shape only. Null SKU or zero units still belong in Bronze.
    payload = F.when(keys.eqNullSafe(expected[table]) & table.isin(list(SCHEMAS)),
                     F.col("raw_json")).otherwise(F.raise_error("Invalid source fields"))
    lines = lines.select(table.alias("source_table"), "source_path",
                         payload.alias("raw_json"))
    event = F.col("source_table") == "events"
    identity = F.from_json("raw_json", "batch_id STRING, row_position BIGINT",
                           {"mode": "FAILFAST"})
    return lines.select(
        "*", F.when(event, identity.batch_id).alias("batch_id"),
        F.when(event, identity.row_position).alias("row_position"),
        F.sha2("raw_json", 256).alias("record_sha256"),
    )


def _audit(rows, delivery):
    """Verify occurrence keys, then fingerprint the multiset independently of file order."""
    stats = rows.groupBy("source_table", "batch_id").agg(
        F.count("*").alias("n"), F.countDistinct("row_position").alias("positions"),
        F.min("row_position").alias("first"), F.max("row_position").alias("last"),
        F.count_if(~F.sha2("raw_json", 256).eqNullSafe(F.col("record_sha256"))
                   | F.col("raw_json").isNull()).alias("damaged"))
    # Only the handful of expected batch summaries may reach the driver.
    expected = {(t, None): n for t, n in delivery.rows.items() if t != "events"}
    expected.update({("events", b): n for b, n in delivery.batches.items()})
    actual = {}
    for stat in stats.limit(len(expected) + 1).collect():
        if stat.damaged:
            raise ValueError("Record digest mismatch")
        actual[stat.source_table, stat.batch_id] = stat.n
        if stat.source_table == "events" and (
                stat.positions != stat.n or stat.first != 0 or stat.last != stat.n - 1):
            raise ValueError("Missing or duplicated event row positions")
    if actual != expected:
        raise ValueError("Unexpected table, batch or occurrence count")

    # Bucket by hash, not SKU. Sort fixed-length digests inside each bucket.
    buckets = rows.groupBy("source_table", "batch_id",
                           F.substring("record_sha256", 1, 3).alias("prefix")).agg(
        F.sha2(F.concat_ws("", F.sort_array(F.collect_list("record_sha256"))),
               256).alias("part"))
    hashes = buckets.groupBy("source_table", "batch_id").agg(
        F.sha2(F.concat_ws("", F.sort_array(F.collect_list(
            F.concat("prefix", "part")))), 256).alias("digest"))
    return {r.batch_id or r.source_table: r.digest for r in hashes.collect()}


def _checksums(directory):
    result = {}
    for path in sorted(directory.iterdir()):
        if path.name.startswith(".") or path.name == "_SUCCESS":
            continue
        if path.is_symlink() or not path.is_file() or path.suffix != ".parquet":
            raise ValueError("Unexpected Bronze file")
        with path.open("rb") as stream:
            result[path.name] = hashlib.file_digest(stream, "sha256").hexdigest()
    if not result:
        raise ValueError("Empty Bronze snapshot")
    return result


def _verified(target):
    marker = target / "_AUDIT.json"
    if (target.is_symlink() or marker.is_symlink() or not marker.is_file()
            or (target / "records").is_symlink()):
        raise ValueError("Incomplete Bronze snapshot")
    audit = json.loads(marker.read_text(encoding="utf-8"))
    if audit.get("version") != 1 or audit.get("files") != _checksums(target / "records"):
        raise ValueError("Bronze integrity check failed")
    return audit


def read_envelopes(spark, target: Path):
    """Verify the immutable files once for a multi-table consumer."""
    audit = _verified(target)
    records = spark.read.schema(ENVELOPE).parquet((target / "records").resolve().as_uri())
    return audit, records


def read_table(spark, target: Path, table: str):
    """Expose typed columns alongside original evidence. Use the envelope for raw audits."""
    _, records = read_envelopes(spark, target)
    return decode_table(records, table)


def decode_table(records, table):
    """Strict projection of a table from verified envelopes."""
    schema = SCHEMAS[table]
    typed = F.from_json("raw_json", schema, {"mode": "FAILFAST"})
    return (records.where(F.col("source_table") == table)
            .select("source_table", "source_path", "raw_json", "record_sha256",
                    "loaded_at", typed.alias("record"))
            .select("record.*", "source_table", "source_path", "raw_json",
                    "record_sha256", "loaded_at"))


def ingest(spark, source: Path, root: Path, *, allow_scale=False):
    """Stage the complete delivery and rename once. Return audit plus replay status."""
    if (spark.sparkContext.master not in ("local[1]", "local[2]")
            or spark.conf.get("spark.sql.session.timeZone") != "UTC"):
        raise RuntimeError("Bronze requires local Spark and UTC")
    if root.is_symlink() or root.resolve().is_relative_to(source.resolve()):
        raise ValueError("Choose an independent local Bronze root")
    root.mkdir(parents=True, exist_ok=True)
    delivery = inspect_delivery(source, root, allow_scale=allow_scale)
    target = root / delivery.key
    rows = _source_rows(spark, delivery).persist(StorageLevel.DISK_ONLY)
    try:
        identity = {"version": 1, "delivery": delivery.key, "rows": delivery.rows,
                    "batches": delivery.batches, "digests": _audit(rows, delivery)}
        if target.exists() or target.is_symlink():
            prior = _verified(target)
            if any(prior.get(k) != v for k, v in identity.items()):
                raise ValueError("Changed content under an existing delivery or batch ID")
            return {**prior, "status": "replayed"}

        instant = datetime.now(timezone.utc)
        with TemporaryDirectory(dir=root, prefix=".stage-") as temp:
            pending = Path(temp) / "snapshot"
            directory = pending / "records"
            uri = directory.resolve().as_uri()
            rows.withColumn("loaded_at", F.lit(instant)).write.mode("errorifexists").parquet(uri)
            staged = spark.read.schema(ENVELOPE).parquet(uri)
            if _audit(staged, delivery) != identity["digests"]:
                raise RuntimeError("Staged Bronze digest mismatch")
            audit = {**identity, "loaded_at": instant.isoformat(), "files": _checksums(directory)}
            (pending / "_AUDIT.json").write_text(
                json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            if target.exists() or target.is_symlink():
                raise FileExistsError("Another writer published this delivery")
            pending.rename(target)
            return {**audit, "status": "published"}
    finally:
        rows.unpersist()
