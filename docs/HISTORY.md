# Incremental inventory and recovery

A warehouse receives a late sale after publishing two days of stock. The corrected history must include both days. Until all checks pass, readers need the last good balances. This workflow stores the processed batches and the resulting facts in the same local version.

## Reproduce the three arrivals

Use the [pinned environment](SETUP.md) from the repository root. The examples use an activated shell on Linux. The same arguments work in PowerShell with the environment's Python executable. Windows and macOS remain untested. Use a fresh state directory for a new scenario and check disk capacity for multiple complete copies.

Generate once. If the tiny delivery already exists, skip generation. If Bronze already exists, start with the history commands.

```sh
python scripts/generate.py --profile tiny --export
python scripts/ingest.py data/sources/tiny
python scripts/history.py data/history/tiny apply data/bronze/tiny tiny-base 2026-01-01 2026-01-02
python scripts/history.py data/history/tiny apply data/bronze/tiny tiny-replay 2026-01-01 2026-01-02
python scripts/history.py data/history/tiny apply data/bronze/tiny tiny-late 2026-01-01 2026-01-02
python scripts/history.py data/history/tiny status
python scripts/history.py data/history/tiny verify data/bronze/tiny
```

Each command runs in a separate process. The state directory connects them. Inspect the version ID, parent ID, ledger, quality counts and daily metrics in the JSON response. The ledger is a map from batch ID to Bronze digest. The operation describes what created the visible version. An exact retry returns that version unchanged, even if the last operation was different.

| Step | Source rows | Accepted | Legs | Jan 1 close A, B | Jan 2 close A, B | Recomputed Gold dates |
|---|---:|---:|---:|---|---|---|
| tiny-base | 4 | 4 | 5 | 5, 2 | 5, 3 | Both days |
| tiny-replay | 5 | 4 | 5 | 5, 2 | 5, 3 | None |
| tiny-late | 6 | 5 | 6 | 4, 2 | 4, 3 | Both days for A |
| Retry tiny-late | 6 | 5 | 6 | 4, 2 | 4, 3 | No new version |

The replay is a new batch containing an already accepted event. A batch retry is a request to process a batch already in the ledger. The former adds audit evidence. The latter does not write a new version.

## Backfill a bounded interval

```sh
python scripts/history.py data/history/tiny backfill data/bronze/tiny 2026-01-02 2026-01-02
python scripts/history.py data/history/tiny verify data/bronze/tiny
```

Backfill uses the existing accepted history and refreshes only the inclusive dates requested. It derives January 2 opening stock from all earlier signed postings. It retains January 1 and keeps the original ledger. Repeating the current backfill is a no-op. A newly arrived transaction belongs in an apply operation so that changes propagate through the end of the window.

### How the calculation works

1. [Read the immutable Bronze audit](../src/inventory/bronze.py). Bind the state to that exact landing and reporting interval. A changed audit, source or date range requires investigation and a new independent state directory.
2. [Resolve changed event IDs](../src/inventory/incremental.py). A left semi join retrieves the old arrivals whose IDs appear in the incoming batch. A left anti join keeps the rest. Reparse the matching raw JSON and classify old and new occurrences together. This allows a conflict to remove a formerly accepted transfer and quarantine earlier replays.
3. Rebuild signed legs from the updated decisions. Subtract the new and old leg multisets in both directions to find additions and removals. If they agree, reuse the previous daily rows. Otherwise recompute the affected SKU and site pairs from the earliest changed date through the last reporting day. Earlier movements supply the opening. Retain other pairs and older days.
4. Reconcile every occurrence, transfer, calendar key and balance. Stage all three datasets, read back each Parquet table and compare its schema and rows in both directions. [Publish the version](../src/inventory/versions.py) only after the complete set passes.
5. Run verify to compare the active version with a separate full calculation from the ledger's Bronze batches. Both sides must have identical ordered column names and types. Spark exceptAll preserves duplicates and compares by position. Check for both missing and extra rows in decisions, legs and daily facts. Compare the quality and balance totals too.

### Storage and rollback

One writer holds a nonblocking local file lock during an update. Readers resolve CURRENT.json once and pin that reference. Each v- directory contains decisions/, legs/, daily/ and _STATE.json. The manifest records the parent, ledger, audit identity, window, operation, counts and file checksums. CURRENT.json contains the version name and manifest digest. A same-filesystem directory rename completes staging. Replacing the small pointer makes the version visible.

To undo the latest operation, inspect status first. Replace EXPECTED_ID below with the exact active version ID, including the v- prefix. The first version has no parent. Run rollback once, check the restored ID and verify that history.

```sh
python scripts/history.py data/history/tiny status
python scripts/history.py data/history/tiny rollback EXPECTED_ID
python scripts/history.py data/history/tiny verify data/bronze/tiny
```

Rollback restores one parent, including its ledger. Undoing a backfill may leave the numbers unchanged. Undoing the late sale restores the original closes. To reapply the sale, run the tiny-late command again. Older versions remain intact. Repeating a rollback with the original expected ID fails safely.

| Symptom | Response |
|---|---|
| Interrupted staging or pointer replacement | Inspect status. Retry the exact batch. A completed switch returns the existing version. An incomplete switch leaves the prior pointer active. |
| Writer active | Wait for the owner to exit. The OS releases the lock. Never delete the lock file to bypass an active writer. |
| Changed source or window | Verify the original landing. Keep separate histories for different sources and reporting windows. |
| Damaged pointer, manifest or files | Stop writes. Preserve the directory. Restore a trusted copy or rebuild the known batches into a separate root from intact Bronze and verify before changing readers. |
| Orphan version after an interruption | Readers ignore unreferenced versions. Preserve them during investigation. Never infer the active version from the newest folder. |

Use a filesystem with reliable local locking and atomic replacement. The tests inject exceptions at staging and pointer publication. They do not simulate disk loss or guarantee durability during a power outage. This implementation is bound to one complete synthetic delivery with fixed dimensions. Incremental decisions and affected daily rows reduce recalculation, while audits and publication still read and write complete snapshots. No scale or speed improvement is claimed.
