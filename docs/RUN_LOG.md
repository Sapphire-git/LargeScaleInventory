# Execution history

## 001 · 17 December 2026 · additional manual run

Started immediately under the manual exception. Both daily slots remain separate. Verified IST before committing. Starting point was [58f73fa72](https://github.com/Sapphire-git/LargeScaleInventory/commit/58f73fa72485403bf8c6bf62f9d05453f08c0a44) on main, with only README.md, no previous log or status, and no open pull requests. Reconstructed the clean initial Git commit and tree using the connector. Publication uses one non-forced expected-head update for the reviewed chain. Remote implementation IDs below are authoritative. The enclosing progress commit can be found with `git log -1 -- docs/RUN_LOG.md` at this checkpoint.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 01–02 | [4426465f9](https://github.com/Sapphire-git/LargeScaleInventory/commit/4426465f9e9f192109b911d2e530980d5a36182f) | docs/REQUIREMENTS.md, docs/DECISIONS.md, docs/ROADMAP.md | Hand trace and design review | 1 · Grain |
| 03 | [fc4e6d960](https://github.com/Sapphire-git/LargeScaleInventory/commit/fc4e6d960a5363af51f23f79c6cfdb2b0ef5c541) | tests/test_acceptance.py | InventoryAcceptance | 2 · Independent ledger |
| 04–05 | [6d41ce042](https://github.com/Sapphire-git/LargeScaleInventory/commit/6d41ce042140c156ee877bcf351676c194d624bd) | configs/local.json, src/inventory/runtime.py, scripts/check_env.py, docs/SETUP.md | tests/test_runtime.py, Spark smoke pending | 3 · Runtime |
| 06 | [cb45d7dfa](https://github.com/Sapphire-git/LargeScaleInventory/commit/cb45d7dfa4331cfce7dc4cd8dfc3317c77a1a7fa) | src/inventory/tiny.py | tests/test_tiny.py | 4 · Synthetic arrivals |

### Review and verification

- Checked the 20 acceptance rows, daily formulas, duplicate boundary before transfer expansion, and transfer totals of zero. The first two days total 7 and 8 network units. The late sale revises them to 6 and 7.
- Created the venv, checked resources and Java, ran compileall, git diff --cached --check and git check-ignore. Reviewed the staged file list. Only the data directory's README is tracked there.
- [Captured commands and output](../reports/run-001.md) include the independent fixture (5 passed in 0.000s) and all Python tests (11 passed in 0.002s including those 5). Zero failures, errors or skips. The smoke guard stopped before Spark startup because offline installation could not resolve PySpark.
- The progress change adds README navigation, status, this history, the run report and the single teaching notebook. No datasets, generated outputs or environments are part of the project history.

### Continue

Phase 2 check 05 is open. Retry with locally available pinned packages. Continue check 07 on deterministic source profiles, dimensions and controlled defects. The [status](STATUS.md) lists remaining gates. Study event date versus arrival date and why deduplication must preserve both legs before attempting incremental processing.

## 002 · 17 December 2026 · evening IST

Resumed main at [12705ab58](https://github.com/Sapphire-git/LargeScaleInventory/commit/12705ab5846f10401b3461c8b10d2a19fd16c88a) at 18:59:11 IST after a fresh 19 min 11 s delay. Only run 001 (manual) was recorded. Verified branch, history, status, decisions, no recorded active writer, no open PR and no duplicate evening entry. The hosted directory was initially empty of project files. Git HTTPS certificate validation failed. Used the connected GitHub API, checked all 22 original blob hashes and reconstructed the local tree. Reviewed local commits are mapped below to their authoritative GitHub IDs. Recheck main before each change and use one expected-head fast-forward for the chain.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 05 | [22e3cddd9](https://github.com/Sapphire-git/LargeScaleInventory/commit/22e3cddd9c358affbb1c3ad7071402d057a17aad) | requirements-linux-py312.lock, scripts/check_notebook.py, docs/SETUP.md | scripts/check_env.py --spark, embedded nbclient | 3 · Runtime |
| 07 | [e8e76a997](https://github.com/Sapphire-git/LargeScaleInventory/commit/e8e76a99775b2b1fd4c4673b5aee0d6b391eb150) | src/inventory/profiles.py, src/inventory/catalog.py | tests/test_profiles.py, tests/spark/test_catalog.py | 5 · Policies |
| 07 | [e4e809efb](https://github.com/Sapphire-git/LargeScaleInventory/commit/e4e809efb6cb9cbf8acce3b5960c70d2b5e99c46) | src/inventory/generator.py, src/inventory/delivery.py, scripts/generate.py | tests/spark/test_generator.py | 6 · Events and delivery |

**Result** · Added checks 05 and 07 to the five previously verified. Installed from a local wheel directory into a new environment. Passed SQL/Parquet, 14 standard-library tests and 10 Spark tests. Counted all profiles including the two explicit scale checks. Exported tiny and small only into disposable directories. The notebook passed nbformat and all seven executable cells using a new embedded IPython kernel. External Jupyter socket startup failed. See [commands, warnings and evidence](../reports/run-002.md).

**Next** · Implement and test check 08. Keep business deduplication out of Bronze. Study why the six tiny occurrences represent five event IDs and why a replay of one whole batch is different from the same movement arriving in another batch.

### 002 · Additional manual Spark verification · 17 December 2026

This manual check started on 12705ab58. Before any publication the main-head guard detected the completed evening update at [7cd992898](https://github.com/Sapphire-git/LargeScaleInventory/commit/7cd9928983629d86b116b463a1c77edd3734352a). Preserved all four commits and integrated this work on that checkpoint. The manual verification extends the same numbered report. Neither daily slot is consumed by the manual check.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 05 | [4a042ee64](https://github.com/Sapphire-git/LargeScaleInventory/commit/4a042ee64f29dd85f10119881b2f841c63f459a7) | scripts/wheels.py, docs/SETUP.md | tests/test_wheels.py, offline smoke | 3 · Runtime |
| 12 (fixture only) | [cd7fe4df5](https://github.com/Sapphire-git/LargeScaleInventory/commit/cd7fe4df5d4d4783af74c05e1e9cfc59c4fa368e) | src/inventory/tiny_check.py, sql/tiny_checkpoints.sql | tests/spark/test_tiny_closes.py | 7 · Spark balances |

**Results** · 39 locked packages installed offline in a new environment, exact freeze match, clean pip check, SQL/Parquet smoke passed. All 17 Python and 11 Spark tests passed. The new query reproduced both days at three checkpoints. The teaching guide passed nbformat and eight cells in a fresh embedded kernel. Read [commands, durations and limitations](../reports/run-002.md). The progress commit updates this history, status, README, evidence and notebook.

**Next** · Check 08, immutable Bronze ingestion. Keep all six arrivals for audit. Study why replay changes the count of arrivals but leaves the balance unchanged. Check 12 still requires durable incremental processing and full-rebuild equivalence.

## 003 · 18 December 2026 · morning IST

Resumed [affc36d1f](https://github.com/Sapphire-git/LargeScaleInventory/commit/affc36d1fdd6242096e11f73959e2616b3e1a6f2) on main after a fresh 19-second delay. The working tree was clean and the remote commit and tree matched. There was no prior entry for this slot, active writer in the log or open pull request. The existing locked environment passed consistency checks. Recheck main and IST before each commit and publish only via one non-forced expected-head update.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 08 | [2717f1efd](https://github.com/Sapphire-git/LargeScaleInventory/commit/2717f1efda8c100a69012793958b25565e6205d6) | src/inventory/manifest.py, src/inventory/delivery.py | tests/test_manifest.py | 8 · Source boundary |
| 08 | [8cb62717c](https://github.com/Sapphire-git/LargeScaleInventory/commit/8cb62717cc0071237407e660299ce8a17782269c) | src/inventory/bronze.py | tests/spark/test_bronze.py | 8 · Stage and verify |
| 08 | [40db00fe9](https://github.com/Sapphire-git/LargeScaleInventory/commit/40db00fe9f23c8ec6f6f6b384abed00e21b60661) | scripts/ingest.py, docs/BRONZE.md, docs/DECISIONS.md | Tiny CLI export and two ingestions | 8 · Retry |

**Result** · Check 08 passed. [Run evidence](../reports/run-003.md) includes 21 Python tests, 15 Spark tests, the two-process retry and nine notebook code cells in a fresh embedded kernel. The progress change updates README.md, docs/SOURCES.md, docs/STATUS.md, this log, the report and notebooks/FINAL_HANDOFF.ipynb.

**Next** · Begin check 09. Validate dimensions, classify event occurrences, reconcile counts and keep the complete Bronze audit intact. Study why two arrivals with the same event ID coexist in Bronze while replaying the same delivery adds zero new rows.

## 004 · 18 December 2026 · evening IST

Started at 19:00 IST after a fresh 20-minute delay from the window opening. Resumed [922c54a9f](https://github.com/Sapphire-git/LargeScaleInventory/commit/922c54a9fd50b56c749a3cd0a428026267e63067) on main. No previous entry for this slot, active writer in the log or open pull request. Git HTTPS certificate verification failed, so the connected GitHub API supplied all 46 tracked files. Verified each blob hash and the clean local snapshot. The local snapshot and local commits are for review. The GitHub IDs below identify the corresponding reviewed trees on the actual parent chain. Recheck main and IST and publish the chain in one non-forced update conditional on the starting SHA.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 09 | [0870971a2](https://github.com/Sapphire-git/LargeScaleInventory/commit/0870971a2dd0fadee96c663929849c1ef8ab74a9) | src/inventory/quality.py | tests/spark/test_quality.py | 9 · Decisions |
| 10 | [084393a1c](https://github.com/Sapphire-git/LargeScaleInventory/commit/084393a1cbb1906e5868c5342814ed74ad7e248e) | src/inventory/movements.py | tests/spark/test_movements.py | 9 · Transfer legs |
| 09–10 | [ae0e89316](https://github.com/Sapphire-git/LargeScaleInventory/commit/ae0e893166930dfadc1d34b0f0093730e59b9a9f) | src/inventory/bronze.py, src/inventory/quality.py, src/inventory/silver.py, scripts/silver.py, docs/SILVER.md, docs/DECISIONS.md | tests/spark/test_silver.py, small CLI export | 9 · Silver snapshot |

**Results** · Checks 09 and 10 passed. All 21 standard-library tests and 28 Spark tests passed. Two small exports gave identical quality reports. The tiny replay still has one T1 transfer with two legs. The late S2 posts on January 1. See [the report](../reports/run-004.md) for commands, the injected failure and notebook verification. The progress commit updates README.md, docs/BRONZE.md, docs/SOURCES.md, docs/STATUS.md, this log, reports/run-004.md and notebooks/FINAL_HANDOFF.ipynb.

**Next** · Check 11, daily Gold balances. Study section 9 of the notebook. Explain why six arrivals can produce five accepted events and six movements, and why equal and opposite changes alone cannot establish transfer correctness.

## 005 · 19 December 2026 · morning IST

Verified [affb1de41](https://github.com/Sapphire-git/LargeScaleInventory/commit/affb1de41f351897c1eacb6f7081ffc080e99985) on main. The checkout was four commits behind. Verified the missing blobs, trees and parent chain through the GitHub connector and fast-forwarded the clean checkout. No open pull request, active writer or prior entry for this slot was found. Used the locked Python environment with local Spark. Publication is a single non-forced fast-forward conditional on the starting head, after time and content checks.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 11 | [2238ad165](https://github.com/Sapphire-git/LargeScaleInventory/commit/2238ad165d99068bed199170d2cfeb8fa3b915cd) | src/inventory/gold.py, sql/daily_inventory.sql | tests/spark/test_gold.py | 10 · Daily model |
| 11 | [2a14d344f](https://github.com/Sapphire-git/LargeScaleInventory/commit/2a14d344f252cdfd69d6ff1fa91d23313d5ddf4f) | src/inventory/gold_checks.py | tests/spark/test_gold_checks.py | 10 · Reconciliation |
| 11 | [2feb5b9c1](https://github.com/Sapphire-git/LargeScaleInventory/commit/2feb5b9c1cd9f43f9955d7769479f68d4da3e744) | src/inventory/reporting.py, src/inventory/storage.py, scripts/gold.py, sql/, docs/GOLD.md | tests/spark/test_reporting.py, small CLI | 10 · Buyer queries and export |

**Results** · Gold matched the hand ledger in three full recomputations. The small pipeline reconciled 10,889 movements into 4,480 unique daily rows and checked the final export. [Commands and evidence](../reports/run-005.md) include all 21 Python tests, 36 Spark tests and 11 executable notebook cells. The progress change updates README.md, decisions, status, this log, the run report and the single handoff notebook.

**Next** · Start check 12. Preserve prior state and use the full-history Gold result as a reference. Compare outputs in both directions following a replay, a late historical change and a bounded backfill. Study how a day with no activity differs from two movements with a net change of zero.

## 006 · 19 December 2026 · evening IST

Resumed [ee5c55429](https://github.com/Sapphire-git/LargeScaleInventory/commit/ee5c554294e57acf696ffd84a5c945b2fbe84bb5) on main at 18:52:28 IST after a fresh 748-second delay. The log showed the morning run and no duplicate evening entry or active writer. No open pull request was found. Git HTTPS certificate verification failed. The clean local tree was four commits behind. Verified the 69 tracked paths using the connected GitHub API, then refreshed the local review snapshot. The implementation IDs below are on the GitHub parent chain. Check main and IST before committing and publish all five commits together with a non-forced update conditional on the initial head.

| Check | GitHub commit | Open from the repository root | Validation | Notebook |
|---|---|---|---|---|
| 13 | [e5da4cae5](https://github.com/Sapphire-git/LargeScaleInventory/commit/e5da4cae5cbf35f39be7e22f4e563846354b42b6) | src/inventory/versions.py | tests/test_versions.py | 11.1 · Publication |
| 12–13 | [830ecbef5](https://github.com/Sapphire-git/LargeScaleInventory/commit/830ecbef5821258bc6cb9ded6579572904a60994) | src/inventory/incremental.py | tests/spark/test_incremental.py | 11.2–11.3 · Change and rebuild |
| 12–13 | [3a3a4cc67](https://github.com/Sapphire-git/LargeScaleInventory/commit/3a3a4cc674a6c4442f4497a8f9c707eea1d09023) | scripts/history.py, docs/HISTORY.md, docs/DECISIONS.md, docs/GOLD.md | Separate CLI processes for tiny and small | 11.4 · Recovery |
| 14 | [6eae6fa1a](https://github.com/Sapphire-git/LargeScaleInventory/commit/6eae6fa1a1398af901e9127bf942ccd399ad1295) | src/inventory/skew.py, src/inventory/runtime.py, scripts/skew.py | tests/spark/test_skew.py, [timed comparison](../reports/skew.md) | 12 · Skew and salting |

**Results** · Checks 12–14 passed. All 26 Python and 42 Spark tests passed. Phase 7 is verified and Phase 8 is underway. The late sale reduced network stock from eight to seven. Restoring the replay version returned it to eight. The small backfill matched all 4,480 daily rows. Direct aggregation had lower median time than salting with AQE off and on. [Commands and evidence](../reports/run-006.md) distinguish external socket restrictions from the successful 13-cell embedded run. The progress commit updates README.md, status, this log, the teaching notebook, reports/run-006.md, reports/skew.md and the four plans and metrics in reports/skew-006/.

**Next** · Check 15. Compare broadcast and sort-merge joins on one verified input, then measure storage and partition choices. Study sections 11 and 12. Explain why a late sale affects a quiet day's opening balance and why one hot SKU does not guarantee a slow shuffle.
