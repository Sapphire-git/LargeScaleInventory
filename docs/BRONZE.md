# Bronze · preserve what arrived

An analyst sees T1 twice. Before deciding whether stock moved twice, an auditor needs the original rows. Bronze accepts the completed synthetic source bundle as a unit. It retains both arrivals. [Silver](SILVER.md) resolves their business meaning.

## Local walkthrough

Use the [pinned environment](SETUP.md) in the repository root. Use one writer and a local filesystem with same-directory atomic rename. The commands work in an activated shell. Linux is the tested platform.

```sh
python scripts/generate.py --profile tiny --export
python scripts/ingest.py data/sources/tiny
python scripts/ingest.py data/sources/tiny
python -m unittest discover -s tests/spark -p "test_bronze.py" -v
```

Generate once only. If an existing completed source is present, start with ingest. The first ingestion prints published, the second replayed with the original load time. The tiny delivery has 13 records across all tables, including six event occurrences. For the small case generate with --profile small --export and ingest data/sources/small-20261217. Do not mix these separate scenarios in one analysis. Both scale profiles require explicit opt-in at generation and ingestion. Bronze scale runs have not been measured. Check disk headroom for source, Spark spill, temporary copies and Parquet first.

In a Python session with src on the import path, inspect the tiny transfer.

```python
from pathlib import Path
from inventory.runtime import local_session
from inventory.bronze import read_table

spark = local_session()
try:
    events = read_table(spark, Path("data/bronze/tiny"), "events")
    events.where("event_id = 'T1'").select(
        "batch_id", "row_position", "event_ts", "ingested_at", "loaded_at"
    ).orderBy("batch_id").show(truncate=False)
finally:
    spark.stop()
```

Expect tiny-base position 2 and tiny-replay position 0. Event time is when the transfer occurred. Arrival time is when each source copy was received. Load time is when this snapshot was written. The two arrivals have the same event time and different arrival times. Neither arrival changes the storage identity of the other.

## Storage contract

| Field or path | Purpose |
|---|---|
| data/bronze/KEY/records | Parquet containing raw envelopes for all six source tables. KEY is tiny or the profile and seed. |
| source_table, source_path | Table and original local part URI. Path is evidence from the first successful load. |
| raw_json, record_sha256 | Original UTF-8 JSON line without its line separator, and a SHA-256 fingerprint of that text. |
| batch_id, row_position | Required event occurrence key, with contiguous positions starting at zero per batch. Null for dimension and policy envelopes. |
| loaded_at | One UTC timestamp for the published snapshot. |
| _AUDIT.json | Contract version, delivery key, counts per table and event batch, content digests, Parquet file checksums and load time. |

The source marker must agree with the selected profile. Readers validate the expected field names and occurrence keys. Each table has an explicit typed schema in [bronze.py](../src/inventory/bronze.py). The raw envelope retains business defects. Typed reads use FAILFAST and can reject incompatible field types. Inspect raw_json in the envelope when diagnosing conversion failures. No business events are discarded by Bronze.

## Identity, replay and recovery

1. Compare input counts and batch keys with the [source contract](SOURCES.md). Reject missing or repeated positions. This check ignores event ID uniqueness.
2. For each table or event batch, bucket the fixed-width record hashes by three hexadecimal digits. Sort hashes within each bucket, hash the concatenation, then sort and hash the prefixed bucket digests. Multiplicity matters. File names and order do not. Changing whitespace within a line changes its digest. The driver receives only small grouped results.
3. Write a private temporary snapshot, reread Parquet, recompute counts and digests and fingerprint its files. Rename the complete directory into place. Readers use only the named snapshot with its audit. Retrying identical input verifies the stored files and returns replayed without replacing them.
4. Reject changed content under the same key, even when row counts agree. Investigate the source and retain both copies separately. Correct the upstream delivery process. Never delete the trusted snapshot to force a retry.

A missing marker means the source is incomplete. Preserve it for investigation and use a fresh source directory. For an interrupted Bronze write, check whether the final directory exists and retry with the original delivery. Orphaned .stage- directories are never read as snapshots. Confirm no writer is active before considering cleanup. If a published checksum fails, stop downstream reads and restore a trusted copy or rebuild in a **separate** root using --root data/bronze-recovery. Compare the audit before changing consumers.

This is logical immutability for a trusted local writer. There is no write-once storage, multi-writer lock, cryptographic signature or power-loss durability guarantee. The digest detects changes relative to the original load. It cannot authenticate the first source. The fixed tiny delivery contains all three named batches. Future incremental processing must consume these in order and compare the resulting history with a full rebuild.
