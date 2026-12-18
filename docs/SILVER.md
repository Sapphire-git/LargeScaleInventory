# Silver · decide what changes stock

A warehouse scanner sends the same transfer twice. Finance needs one posting at each site. An auditor needs both messages and the reason the second one had no effect. Keep one decision per **occurrence** and generate movements from **accepted events** only.

## Run from the project root

Use the [local environment](SETUP.md). The commands below work in an activated shell. Linux x86_64 was tested. If [Bronze](BRONZE.md) already exists, start with the third command. Export once into a new local directory. Omit `--export` to repeat validation without publishing files.

```sh
python scripts/generate.py --profile small --export
python scripts/ingest.py data/sources/small-20261217
python scripts/silver.py data/bronze/small-20261217 --export data/silver/small-20261217
python scripts/silver.py data/bronze/small-20261217
python -m unittest discover -s tests/spark -p "test_silver.py" -v
```

For the six-row demo use the [tiny Bronze steps](BRONZE.md) followed by `python scripts/silver.py data/bronze/tiny`. Keep unrelated synthetic profiles separate. The million and large profiles require explicit opt-in. Silver scale runs have not been measured. Allow space for Spark scratch data, caches and staging.

## From source occurrence to decision

| Boundary | Rule | Failure handling |
|---|---|---|
| Delivery | Verify Bronze checksums and counts. Select a nonempty set of known batches, each once. | Stop if the source is damaged or the selection is ambiguous. |
| Dimensions | Require nonempty tables, unique keys, required attributes, valid product and policy references, and 0 ≤ reorder point < target ≤ maximum. | Stop before joining events. An arbitrary dimension winner can change many results. |
| Event types | Spark 4 VARIANT distinguishes JSON numbers from quoted text. Accept integer quantities in signed 64-bit range. Require UTC timestamps in the source format with seconds and Z. | Preserve raw JSON, batch, position, location and digest. Record one reason in check order. |
| Business validity | Validate event ID, SKU, site, kind, time order, quantity, sales channel and destination. Verify each involved SKU and site pair has a policy. | Keep invalid rows out of the ID comparison. Preserve valid late events on their original event date. |
| Event identity | Compare typed kind, SKU, origin, destination, quantity, event time and channel over all selected batches per ID. Use case-sensitive identifiers. | Quarantine every valid occurrence of an ID with different payloads. Otherwise accept the earliest arrival and mark repeats as duplicates. |
| Movement | Emit one signed leg per ordinary event or two opposite legs per transfer. | Reject the entire output if a leg goes missing or disagrees with its accepted event. |

The classifier in [quality.py](../src/inventory/quality.py) uses a Spark window over event ID. A window computes across related rows while keeping every original row. A typed struct groups the business fields into one comparable value. For one ID, equal minimum and maximum structs mean every valid payload agrees. Null optional fields stay in their original positions. A separate minimum struct orders arrivals by ingestion timestamp, batch ID and row position. Invalid rows contribute a null struct to these aggregates. A later valid conflict can therefore invalidate both a former winner and its duplicates when history is recalculated.

### Why counts differ

| Tiny input so far | Source | Accepted | Duplicate | Quarantined | Legs |
|---|---:|---:|---:|---:|---:|
| Base | 4 | 4 | 0 | 0 | 5 |
| Base and replay | 5 | 4 | 1 | 0 | 5 |
| Base, replay and late | 6 | 5 | 1 | 0 | 6 |

T1 contributes −2 at A and +2 at B once. S2 contributes −1 at A on January 1 even though its arrival was January 3. These are recomputed prefixes of one snapshot. Durable incremental processing and rollback are separate milestones.

For the small profile with seed 20261217, 9,920 accepted + 10 duplicate + 70 quarantined = 10,000 source occurrences. The 70 include 20 conflicting occurrences and ten each for missing SKU, unknown SKU, unknown warehouse, invalid quantity and self-transfer. Ten late accepted events are already included in the 9,920. The 969 transfers each add a second posting, giving 10,889 legs. A zero network sum alone cannot detect a transfer posted at the wrong sites or for the wrong quantity.

## Inspect or export

In a Python session at the root, use the installed environment and put src on the import path. The following example assumes the small Bronze directory exists.

```python
from pathlib import Path
import sys

sys.path.insert(0, str(Path("src").resolve()))
from inventory.runtime import local_session
from inventory.silver import silver_snapshot

spark = local_session()
try:
    with silver_snapshot(spark, Path("data/bronze/small-20261217")) as result:
        result.quarantine.groupBy("reason").count().orderBy("reason").show()
        result.legs.where("kind = 'transfer'").groupBy("event_id").sum("delta").show(5)
finally:
    spark.stop()
```

Expect six quarantine reasons and a net of zero for each displayed transfer. [movements.py](../src/inventory/movements.py) checks every leg against its source, including lineage, signed quantity and destination. The full outer join detects extra rows and entirely missing postings. The [Silver context](../src/inventory/silver.py) releases cached decision and movement frames on exit. Consume them inside the block.

| Export | Grain and use |
|---|---|
| decisions/ | One row per batch ID and position. Read the parent directory to recover status from Parquet partitions. Quarantined rows retain evidence and a reason. |
| legs/ | One row per accepted event ID and leg. Aggregate delta by event date, SKU and warehouse. |
| policies/ | One row per eligible SKU and warehouse. Use this population for quiet days. |
| _QUALITY.json | Source delivery, batch list, digests, decision counts, reasons, late count, accepted transfers and leg count. |

The optional exporter compares column names and types, then compares both directions with `exceptAll`, which preserves repeated rows. It stages all tables together and renames the directory only after successful validation. Use a single writer and a local filesystem supporting same-directory rename. A failure before rename leaves the destination unpublished. Inspect the error, verify Bronze and retry in a fresh destination if the old one exists. Never edit the input to make a failed check pass. The local snapshot has no current-version pointer or multi-writer coordination yet.
