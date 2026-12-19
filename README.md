# LargeScaleInventory

**Large-Scale Inventory Processing — End-to-End Data Engineering**

How many units of one product are available in each warehouse when a transfer is delivered twice and a sale arrives a day late? This project is building an offline, local-mode PySpark pipeline for a fictional retailer. All data is synthetic.

[Project status](docs/STATUS.md) · [Teaching notebook](notebooks/FINAL_HANDOFF.ipynb) · [Source generation](docs/SOURCES.md) · [Bronze ingestion](docs/BRONZE.md) · [Silver movements](docs/SILVER.md) · [Gold balances](docs/GOLD.md) · [Test evidence](reports/run-005.md) · [Roadmap](docs/ROADMAP.md)

## Reproduce the first result

From the project root with Python 3.12, run the independent accounting check, then the standard-library suite. Neither requires Spark or network access.

```sh
python -m unittest discover -s tests -p "test_acceptance.py" -v
python -m unittest discover -s tests -v
```

| Source history | Day 1 close (A, B) | Day 2 close (A, B) |
|---|---|---|
| Receipt 10 at A, sale 3 at A, transfer 2 to B, next-day return 1 at B | (5, 2) | (5, 3) |
| Replay transfer T1 | (5, 2) | (5, 3) |
| Late day 1 sale of 1 at A | (4, 2) | (4, 3) |

The [Gold integration test](tests/spark/test_gold_checks.py) reproduced all 12 balances from synthetic JSON through Bronze and Silver. It rebuilt each history independently. The earlier [fixture query](sql/tiny_checkpoints.sql) remains available for comparison. Incremental processing and rollback remain under development.

## Run the local Spark source

After [installing the pinned environment](docs/SETUP.md), run from the repository root. The source previews print counts and write no datasets.

```sh
python scripts/check_env.py --spark
python -m unittest discover -s tests/spark -p "test_tiny_closes.py" -v
python scripts/generate.py
python scripts/generate.py --profile small --seed 20261217
python -m unittest discover -s tests/spark -v
python scripts/check_notebook.py --embedded
```

The small profile produced 10,000 occurrences, 9,980 distinct event IDs and 160 product-site policies. Of the repeated IDs, 10 were exact business replays and 10 had conflicting quantities. The distinction determines which records can affect stock. See [the source contract](docs/SOURCES.md) for expected downstream classifications and optional local JSON export. The [run report](reports/run-002.md) distinguishes source counts from end-to-end evidence.

## Replay a tiny Bronze delivery

In a fresh checkout, export the synthetic source once. Run the ingestion twice to verify the second run leaves the snapshot unchanged.

```sh
python scripts/generate.py --profile tiny --export
python scripts/ingest.py data/sources/tiny
python scripts/ingest.py data/sources/tiny
```

The first run publishes an audited Parquet snapshot. The second reports replayed with the original load time. Bronze keeps six arrivals, including both copies of T1. [The Bronze tests](reports/run-003.md) also verified that changing one quantity without changing the batch ID stops ingestion. Silver resolves both occurrences before expanding the transfer.

## Inspect the Silver decisions

After the tiny Bronze walkthrough, run the following in the same environment. The preview checks the input, posts movements and prints the quality report.

```sh
python scripts/silver.py data/bronze/tiny
```

Six arrivals give five accepted events, one duplicate and six signed movements. T1 moves two units from A to B once. The late sale reduces A on January 1. Replaying the transfer creates no extra movements.

| Small synthetic delivery | Verified count |
|---|---:|
| Input arrivals | 10,000 |
| Accepted events | 9,920 |
| Duplicate arrivals | 10 |
| Quarantined arrivals | 70 |
| Transfers within accepted events | 969 |
| Signed movements | 10,889 |

Each transfer creates two movements, which explains the extra 969 rows. The [Silver walkthrough](docs/SILVER.md) covers the reason codes, exact posting checks and optional Parquet export. The [test report](reports/run-004.md) records the interrupted publication and successful retry.

## Build daily balances

After generating and ingesting the tiny input once, run the following command from the project root. It computes Silver, reconciles Gold and previews three Spark SQL reports. Use a fresh export directory.

```sh
python scripts/gold.py data/bronze/tiny --start 2026-01-01 --end 2026-01-02 --preview --export data/gold/tiny
```

A closes at 4 on both days after the late sale. B closes at 3 on day two, exactly at its trigger. Replenishing to its target of 8 requires 5 units.

The [small rehearsal](reports/run-005.md) produced 4,480 daily rows for 160 eligible pairs across 28 days. On January 28 the synthetic network held 10,674 net units, yet 31 pairs had negative balances. Aggregate stock alone hides local shortages. See the [Gold guide](docs/GOLD.md) for query details and limitations.

## Target flow

```mermaid
flowchart TD
    A["Synthetic arrivals"] --> B["Bronze · immutable inputs"]
    B --> C["Silver · identify valid events"]
    C --> D["Paired transfers and other movements"]
    C --> Q["Duplicates and rejected rows"]
    D --> E["Gold · closing stock by day, SKU and warehouse"]
    E --> F["Reconcile and publish"]
```

Use [requirements](docs/REQUIREMENTS.md) for metrics and mappings, [decisions](docs/DECISIONS.md) for recovery and design trade-offs, [setup](docs/SETUP.md) for isolated installation and [run log](docs/RUN_LOG.md) for the Git timeline. Reusable Python lives in `src/inventory/`, settings in `configs/`, checks in `tests/` and `scripts/`, and reviewed evidence in `reports/`. The `sql/` directory holds the daily model and analytical queries. Generated files stay local under `data/`.
