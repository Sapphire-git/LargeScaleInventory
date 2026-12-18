# IN PROGRESS · 18 December 2026

Run 003 · **8 of 20 acceptance checks verified (40% by count)** in the [roadmap](ROADMAP.md). Phases 1–4 have passed their checks. Phase 5 begins with Silver validation. Each check counts once regardless of effort.

| Check | Evidence |
|---|---|
| 01 | Reviewed the [requirements](REQUIREMENTS.md) for the two-day example, zero opening, policy boundaries and negative closing. |
| 02 | Reviewed the [architecture and event flow](DECISIONS.md), dictionary, source-to-target rules and paired transfer trace. |
| 03 | Independent ledger passed all 5 tests. |
| 04 | Isolated Python preflight, project layout, ignored paths and configuration tests passed. |
| 05 | A fresh Linux Python 3.12 environment installed 39 locked packages from local wheels. Spark 4.0.1 returned 5 through SQL and Parquet. |
| 06 | Repeatability, UTC, replay identity and three arrival checkpoints passed for the tiny generator. |
| 07 | All five source sizes passed aggregate checks. Tested dimensions, policies, event types, seed, skew, defects, partition independence, capacity guards and safe JSON delivery. |
| 08 | [Bronze](BRONZE.md) preserved tiny and small records. Verified identical replay, changed content rejection, position checks, failure cleanup, retry and file damage detection. |

[Run 003 evidence](../reports/run-003.md) · [Run 002 evidence](../reports/run-002.md) · [Implementation commits](RUN_LOG.md) · [Teaching notebook](../notebooks/FINAL_HANDOFF.ipynb) · [Source contract](SOURCES.md)

**Open** · Checks 09–20. The latest notebook passed nbformat and nine cells with a fresh embedded kernel. External Jupyter startup remains unverified in the hosted runtime. The earlier tiny SQL check uses source frames directly. It does not prove Silver classification, Gold results, incremental recovery or full rebuild equivalence. Tuning, operations, portfolio and final rehearsal remain open.

**Resume** · Check main and the latest log. Start with `read_table` in [bronze.py](../src/inventory/bronze.py). Validate dimension uniqueness before joining. Separate invalid rows, conflicting payloads and identical replays. Reconcile one classification per source occurrence. Tiny should yield five accepted and one duplicate. For small, test the expected 9,920 accepted, 10 duplicates and 70 quarantined against actual Spark results. Then test both legs of each transfer.
