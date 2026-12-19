# IN PROGRESS · 19 December 2026

Run 005 · **11 of 20 acceptance checks verified (55% by count)** in the [roadmap](ROADMAP.md). Phases 1–6 have passed their checks. Phase 7 begins with incremental state. Each check counts once regardless of effort.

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

[Run 005 evidence](../reports/run-005.md) · [Run 004 evidence](../reports/run-004.md) · [Run 003 evidence](../reports/run-003.md) · [Run 002 evidence](../reports/run-002.md) · [Implementation commits](RUN_LOG.md) · [Teaching notebook](../notebooks/FINAL_HANDOFF.ipynb) · [Source contract](SOURCES.md)

**Open** · Checks 12–20. Current validation covers full recalculation from selected history only. A fresh embedded kernel passed all 11 executable cells. External Jupyter socket startup remains unverified. Versioned incremental recovery, measured tuning, operations, portfolio preparation and clean release rehearsal are pending.

**Resume** · Verify main and the last log entry. Implement a persistent processed-batch ledger and use [the full-history path](../src/inventory/reporting.py) as the reference. Apply tiny-base, tiny-replay and tiny-late in sequence. Reclassify all occurrences of affected IDs including prior conflicts, recalculate affected dates from a verified opening and compare incremental and full histories in both directions. Verify idempotent retries and a date-range backfill before crediting check 12.
