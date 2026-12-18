# IN PROGRESS · 18 December 2026

Run 004 · **10 of 20 acceptance checks verified (50% by count)** in the [roadmap](ROADMAP.md). Phases 1–5 have passed their checks. Phase 6 begins with daily Gold balances. Each check counts once regardless of effort.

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
| 09 | [Silver](SILVER.md) checked dimension integrity and classified all 10,000 small occurrences. Verified conflicts, cross-batch replays, late events, invalid types and quarantine reasons. |
| 10 | Verified each of the 969 accepted small transfers had two opposite legs at the correct sites. Confirmed 10,889 movements in all. A simulated interruption before publication left no visible output. |

[Run 004 evidence](../reports/run-004.md) · [Run 003 evidence](../reports/run-003.md) · [Run 002 evidence](../reports/run-002.md) · [Implementation commits](RUN_LOG.md) · [Teaching notebook](../notebooks/FINAL_HANDOFF.ipynb) · [Source contract](SOURCES.md)

**Open** · Checks 11–20. The teaching notebook passed nbformat and ten code cells in a fresh embedded IPython kernel. The host rejected external Jupyter startup. Daily Gold, incremental rebuild equivalence, versioned recovery, measured tuning, operations, portfolio work and the full release rehearsal remain open.

**Resume** · Verify main and the last log entry. Use `silver_snapshot` in [silver.py](../src/inventory/silver.py) and consume `result.legs` and `result.policies` inside its context. For check 11, build a bounded UTC day grid for eligible pairs, aggregate signed postings, carry forward quiet days and test negative, stockout, reorder and excess boundaries. Compare all three tiny prefixes to the independent ledger before running small. Keep the earlier fixture SQL separate from the new daily model.
