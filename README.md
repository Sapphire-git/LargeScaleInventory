# LargeScaleInventory

**Large-Scale Inventory Processing — End-to-End Data Engineering**

How many units of one product are available in each warehouse when a transfer is delivered twice and a sale arrives a day late? This project is building an offline, local-mode PySpark pipeline for a fictional retailer. All data is synthetic.

[Project status](docs/STATUS.md) · [Teaching notebook](notebooks/FINAL_HANDOFF.ipynb) · [Test evidence](reports/run-001.md) · [Roadmap](docs/ROADMAP.md)

## Reproduce the first result

From the project root with Python 3.12, run the independent accounting check, then the complete current Python suite. Neither requires Spark or network access.

```sh
python -m unittest discover -s tests -p "test_acceptance.py" -v
python -m unittest discover -s tests -v
```

| Source history | Day 1 close (A, B) | Day 2 close (A, B) |
|---|---|---|
| Receipt 10 at A, sale 3 at A, transfer 2 to B, next-day return 1 at B | (5, 2) | (5, 3) |
| Replay transfer T1 | (5, 2) | (5, 3) |
| Late day 1 sale of 1 at A | (4, 2) | (4, 3) |

The independent ledger checks manual answers. The tiny generator produces events in memory. Spark execution, pipeline correctness and scale remain unverified.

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

Use [requirements](docs/REQUIREMENTS.md) for metrics and mappings, [decisions](docs/DECISIONS.md) for recovery and design trade-offs, [setup](docs/SETUP.md) for isolated installation and [run log](docs/RUN_LOG.md) for the Git timeline. Reusable Python lives in `src/inventory/`, settings in `configs/`, checks in `tests/` and `scripts/`, and reviewed evidence in `reports/`. The `sql/` directory is reserved for analytical queries. Generated files stay local under `data/`.
