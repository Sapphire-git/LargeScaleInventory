# IN PROGRESS · 17 December 2026

Run 001 is the additional manual session. **5 of 20 checks verified (25% by count)** in the [roadmap](ROADMAP.md). Check weights do not predict effort. Phase 1 is verified. Phase 2 is the first unfinished phase. Only the independent tiny generator from Phase 3 has also been checked.

| Check | Evidence |
|---|---|
| 01 | Reviewed the [requirements](REQUIREMENTS.md) for the two-day example, zero opening, policy boundaries and negative closing. |
| 02 | Reviewed the [architecture and event flow](DECISIONS.md), dictionary, source-to-target rules and paired transfer trace. |
| 03 | Independent ledger passed all 5 tests. |
| 04 | Isolated Python preflight, project layout, ignored paths and configuration tests passed. |
| 06 | Repeatability, UTC, replay identity and three arrival checkpoints passed for the tiny generator. |

[Commands and actual results](../reports/run-001.md) · [Implementation commits](RUN_LOG.md) · [Teaching notebook](../notebooks/FINAL_HANDOFF.ipynb)

**Open** · Check 05 and checks 07–20. The hosted environment lacks PySpark, Py4J and notebook dependencies. No Spark validation, full pipeline, performance evidence or release certification yet.

**Resume** · Check main and recent history first. Retry the isolated local install and SQL/Parquet smoke if dependencies are available. Continue the deterministic dimensions, thresholds, defects and bounded size profiles independently. Keep the five manual tests unchanged as an independent reference. Confirm actual Spark results separately.
