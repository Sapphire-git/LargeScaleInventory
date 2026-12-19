# Gold · daily stock and buyer decisions

The fact table has one row per UTC event date, product and eligible warehouse. SKU and warehouse keys link to the product and facility dimensions. The policy table defines which pairs exist. Its thresholds are constant over the synthetic history and copied onto each fact row for explainability.

## Build a first snapshot

Activate the [pinned environment](SETUP.md) and use the repository root. These examples work in an activated terminal. Linux is verified. PowerShell can use the same commands after activation. Use fresh export paths. If the source already exists, omit generation. Replaying an identical Bronze delivery is safe.

```sh
python scripts/generate.py --profile tiny --export
python scripts/ingest.py data/sources/tiny
python scripts/gold.py data/bronze/tiny --start 2026-01-01 --end 2026-01-02 --preview --export data/gold/tiny
```

The last command reads audited Bronze, constructs the checked Silver snapshot in memory, builds Gold and runs the [reconciliation](../src/inventory/gold_checks.py). The preview shows at most ten rows per query. Export stores daily Parquet under daily/ and a _BALANCES.json report with Silver lineage and Gold checks. Without --export, no snapshot is saved. The output must be a new directory outside the input. The writer checks schema and both directions of exceptAll on the staged files before a local rename. A failed check leaves the output unpublished. Verify the input and retry in a fresh destination. Never overwrite a trusted snapshot.

## Which day owns the stock?

Use the date of the movement. A late sale changes its original day and all later opening balances. Selecting a subset of ingestion batches changes the information available at calculation time. The following two commands reproduce the first two histories. The unrestricted command above includes the late sale.

```sh
python scripts/gold.py data/bronze/tiny --start 2026-01-01 --end 2026-01-02 --batch tiny-base
python scripts/gold.py data/bronze/tiny --start 2026-01-01 --end 2026-01-02 --batch tiny-base --batch tiny-replay
```

| Selected arrivals | Jan 1 close (A, B) | Jan 2 close (A, B) | Movements |
|---|---|---|---:|
| Base | (5, 2) | (5, 3) | 5 |
| Base and replay | (5, 2) | (5, 3) | 5 |
| All, including late sale | (4, 2) | (4, 3) | 6 |

These are three full recalculations. Passing only the late batch would discard history. Use [versioned history](HISTORY.md) to apply the next batch without discarding the prior ledger, backfill a date range and restore a parent version.

## Inside the fact table

| Columns | Interpretation |
|---|---|
| opening, closing | Opening is the preceding close. Before the range, sum the complete earlier signed history for each pair. Closing is available stock in this model. No reservations or damaged returns are modelled. |
| receipts, sales, returns, transfer_in, transfer_out | Nonnegative units by direction. Sales and transfer_out are shown as positive quantities for reporting. |
| adjustments | Signed corrections. Preserve the direction. |
| net_change | Receipts + returns + transfer_in + adjustments − sales − transfer_out. Adding this to opening gives closing. |
| movement_count | Number of Silver legs that day. Two offsetting postings can produce zero change without being a quiet day. |
| stockout, negative | Closing at or below zero signals a stockout. A strictly negative close also requires investigation. No clipping. |
| reorder_point, target_stock, max_stock | Trigger, replenishment target and upper limit from the eligible policy. |
| reorder, reorder_units | At or below the trigger, recommend target_stock − closing. Otherwise recommend zero. This is an analytical suggestion, never an order. |
| excess_units | Units above max_stock, otherwise zero. |

The [model](../sql/daily_inventory.sql) aggregates legs before joining the bounded calendar. Missing movement amounts become zero. A running sum partitioned by SKU and warehouse carries prior stock through quiet days. For local safety, each query supports 1–366 inclusive days and at most 2,000,000 daily rows. Narrow the period if the calendar exceeds that cap. Retain the prior movement history. An explicit --allow-scale is needed for the two large input profiles. Only tiny and small Gold have been exercised.

## Analytical questions

- [Warehouse snapshot](../sql/warehouse_snapshot.sql) compares sites for one closing date. Add excess units across SKUs to identify excess inventory even when other items are short.
- [Replenishment](../sql/replenishment.sql) returns SKU-level recommendations, prioritizing negative balances for investigation. In the final tiny case B closes at 3 against a target of 8, so the suggested quantity is 5.
- [Network trend](../sql/inventory_trend.sql) adds movement and stock by date across warehouses. Transfers cancel. Do not add closing stock across dates. A January 1 close of 6 followed by a January 2 close of 7 means the network gained one unit.

Use `Gold.analyses(as_of)` in [reporting.py](../src/inventory/reporting.py) to bind the DataFrame and date to these templates. In the teaching notebook the SQL runs inside a local PySpark session. The warehouse and replenishment queries use the requested date. The trend spans the reporting interval.

## Failure checks

The audit verifies unique daily keys, coverage, opening continuity, signed components, movements, policy limits, flags and recommendations. It independently sums all Silver legs through the cutoff and compares the result for each SKU and site. Equal network totals alone can hide a misplaced transfer. If a carry-forward fails, inspect the policy key, first-day opening and quiet-day row before examining the window. If the export fails after these checks, inspect free disk, output path and filesystem rename support. The disposable test deliberately interrupts rename, then confirms a retry and a refusal to replace the published result.
