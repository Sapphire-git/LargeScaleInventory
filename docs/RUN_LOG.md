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
