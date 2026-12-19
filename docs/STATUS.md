# IN PROGRESS · 19 December 2026

Run 006 · **14 of 20 acceptance checks verified (70% by count)** in the [roadmap](ROADMAP.md). Phases 1–7 have passed their checks. Phase 8 is in progress. Each check counts once regardless of effort.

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
| 11 | [Gold](GOLD.md) matched all 12 tiny closes, preserved quiet days and negative stock, tested policy boundaries and reconciled 4,480 unique small daily rows. Verified all three SQL reports and a staged export. |
| 12 | [Incremental history](HISTORY.md) matched the independent two-day answers after base, replay and late arrivals. Both directions of the full rebuild comparison passed after tiny and small backfills. |
| 13 | Verified reader visibility on interruption, exact retry, guarded rollback, rejection of damaged files and reconciliation after restoring the prior ledger. |
| 14 | [Measured skew](../reports/skew.md) on the same small snapshot, with four timed pairs per AQE setting. Verified all 40 SKU results, captured four plans, task metrics and a solved exercise. |

[Run 006 evidence](../reports/run-006.md) · [Run 005 evidence](../reports/run-005.md) · [Run 004 evidence](../reports/run-004.md) · [Run 003 evidence](../reports/run-003.md) · [Run 002 evidence](../reports/run-002.md) · [Implementation commits](RUN_LOG.md) · [Teaching notebook](../notebooks/FINAL_HANDOFF.ipynb) · [Source contract](SOURCES.md)

**Open** · Checks 15–20. Remaining work covers Spark joins and storage experiments, structured logging and operational metrics, orchestration, portfolio materials, a clean end-to-end release rehearsal and final handoff. The external Jupyter process cannot start here because socket discovery is restricted. A fresh embedded kernel passed all 13 executable cells through nbclient in a disposable copy.

**Resume** · Verify main, the latest log entry and the measured [skew comparison](../reports/skew.md). Begin check 15 by comparing broadcast and sort-merge joins against the same verified movements and unique product dimension. Check join cardinality, both row differences, actual operators and task counts. Continue with storage, partition pruning, predicate pushdown, small files, repartition versus coalesce and caching. Keep generated inputs and event logs local.
