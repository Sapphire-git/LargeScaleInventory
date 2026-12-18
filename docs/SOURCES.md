# Generate and inspect synthetic inputs

Use the [offline environment](SETUP.md) from the repository root. The first two commands print a small aggregate without saving rows. The third creates a new local JSON delivery. Never commit the contents of data/sources.

```sh
python scripts/generate.py
python scripts/generate.py --profile small --seed 20261217
python scripts/generate.py --profile tiny --export
python -m unittest discover -s tests/spark -v
```

## Capacity and reproducibility

| Profile | Occurrences | Products | Sites | Policies | Minimum available RAM |
|---|---:|---:|---:|---:|---:|
| tiny | 6 | 1 | 2 | 2 | 2 GiB |
| small | 10,000 | 40 | 4 | 160 | 2 GiB |
| medium | 100,000 | 400 | 8 | 3,200 | 3 GiB |
| million | 1,000,000 | 1,000 | 8 | 8,000 | 4 GiB |
| large | 2,000,000 | 2,000 | 8 | 16,000 | 4 GiB |

The last two require --allow-scale. Inspect CPU, RAM and free disk first. Use local storage with room for Spark scratch files. The guard requires at least one CPU and free disk of 2 GiB plus 1 KiB per occurrence. These are source-generation checks only. They cannot predict shuffle or full pipeline space. Choose tiny when in doubt. Use the larger profiles only as an explicit experiment.

Tiny always uses the same hand-written batches. For other profiles, keep the Spark version, profile and integer seed (0 through 2147483647) fixed. Spark range supplies stable row positions. Hashing the logical ID with a seed and a separate label for each field makes choices independent of task order. Compare logical rows, not partition filenames or file order. Different profiles and seeds represent separate scenarios. Do not mix them in one history.

Each SKU maps to a category and supplier. Sites include warehouses and distribution centres. Every SKU is eligible at every site in this simulation. In a real retailer, use an assortment table to restrict the pairs. Policy values are stable by pair. Tiny uses reorder 3, target 8 and maximum 12.

## Event contract

See [field meanings](REQUIREMENTS.md). The delivery adds batch_id and zero-based row_position to identify each occurrence. The tiny events directory contains three batch IDs in the same delivery. Process tiny-base, tiny-replay and tiny-late in that order. Each other profile emits one batch. The source clock covers January 1–28, 2026 UTC for generated events, with late arrivals through January 30. Receipts, sales, returns, adjustments and transfers use approximate weights of 20%, 55%, 8%, 7% and 10%. This simulates movement patterns without checking available inventory. Negative stock remains possible. Roughly 60% of the generated occurrences target SKU-1 to support the later skew experiment.

For every 1,000 generated occurrences, row_position modulo 1,000 controls the following cases. They are intentionally disjoint.

| Position | Input | Expected Silver treatment |
|---|---|---|
| 0, 1 | Same ID and payload with different arrival times | Accept first, count second as duplicate |
| 2, 3 | Same ID, two valid quantities differing by two | Quarantine both |
| 4 | Null SKU | Quarantine |
| 5 | Zero quantity | Quarantine |
| 6 | Unknown SKU | Quarantine |
| 7 | Two-day arrival delay | Accept using event date |
| 8 | Self-transfer | Quarantine |
| 9 | Unknown warehouse | Quarantine |

Small reconciled to 9,920 accepted events + 10 duplicate occurrences + 70 quarantined occurrences = 10,000. The [Silver tests](../reports/run-004.md) verified these counts. Never use positions as classification rules. The tiny replay is also a cross-day arrival, so two tiny rows arrive after their event day while only one adds a new historical event.

## File boundary

Export creates data/sources/tiny or data/sources/PROFILE-SEED. Each of categories, suppliers, products, warehouses, policies and events is a directory of UTF-8 JSON lines with explicit nulls. Spark writes local part files. The writer checks expected counts by reading back with explicit schemas and renames a temporary manifest to _READY.json last. Consumers must require that marker and verify the delivery. Count verification cannot detect every content change. [Bronze](BRONZE.md) compares digests of the original records independently on replay.

The writer refuses to reuse a directory, including an interrupted delivery. Preserve an incomplete delivery for investigation. Regenerate in a separate disposable checkout or pass a new empty local parent directory to write_delivery with the same profile and seed. Never delete a published batch to force a retry. The marker only signals a finished source export. It does not publish analytical data.
