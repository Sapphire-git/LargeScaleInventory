# IN PROGRESS · 17 December 2026

Run 002 · **7 of 20 acceptance checks verified (35% by count)** in the [roadmap](ROADMAP.md). The figure measures checks, not elapsed effort. Phases 1–3 have passed their checks. Phase 4, immutable Bronze ingestion, is next.

| Check | Evidence |
|---|---|
| 01 | Reviewed the [requirements](REQUIREMENTS.md) for the two-day example, zero opening, policy boundaries and negative closing. |
| 02 | Reviewed the [architecture and event flow](DECISIONS.md), dictionary, source-to-target rules and paired transfer trace. |
| 03 | Independent ledger passed all 5 tests. |
| 04 | Isolated Python preflight, project layout, ignored paths and configuration tests passed. |
| 05 | A fresh Linux Python 3.12 environment installed 39 locked packages from local wheels. Spark 4.0.1 returned 5 through SQL and Parquet. |
| 06 | Repeatability, UTC, replay identity and three arrival checkpoints passed for the tiny generator. |
| 07 | All five source sizes passed aggregate checks. Tested dimensions, policies, event types, seed, skew, defects, partition independence, capacity guards and safe JSON delivery. |

[Run 002 evidence](../reports/run-002.md) · [Implementation commits](RUN_LOG.md) · [Teaching notebook](../notebooks/FINAL_HANDOFF.ipynb) · [Source contract](SOURCES.md)

**Open** · Checks 08–20. The current notebook passed nbformat and a fresh embedded kernel. The hosted environment blocked external Jupyter socket startup. The manual verification matched all 12 tiny Spark balance rows to the independent ledger. It passed 17 Python tests and 11 Spark tests, plus all eight notebook code cells. Check 12 remains open until the full incremental pipeline and a rebuild agree. Silver reconciliation, recovery, measured tuning and release rehearsal are pending.

**Resume** · Verify main, run log and available packages. Follow [setup](SETUP.md) in a fresh workspace. Start check 08 with the ready tiny JSON delivery. Preserve each original line with explicit schema, occurrence key, source path, batch digest, load metadata and counts. Prove identical replay is a no-op, changed content under an existing ID fails, and incomplete deliveries are rejected. Trace T1 across its two distinct batches before implementing Silver deduplication.
