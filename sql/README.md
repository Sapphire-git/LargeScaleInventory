# Analytical queries

[daily_inventory.sql](daily_inventory.sql) builds the daily fact over checked Silver movements. [Gold reporting](../docs/GOLD.md) explains the warehouse, buyer and trend queries and how Python binds their inputs. Filter to one reporting date before adding balances across warehouses. Across dates, add movement quantities or compare closing snapshots.

[tiny_checkpoints.sql](tiny_checkpoints.sql) takes two DataFrame parameters from [tiny_closes](../src/inventory/tiny_check.py). Run `python -m unittest discover -s tests/spark -p "test_tiny_closes.py" -v` at the project root. This example is limited to the fixed, valid fixture. It compares three arrival prefixes in one query. The destination leg is emitted only after removing the identical business replay. The exercise deliberately excludes conflicts, bad references, general date ranges, durable writes and incremental state.
