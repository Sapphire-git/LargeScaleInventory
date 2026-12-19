# Architecture decisions

Design for local execution. The diagrams show the target system. Consult the run log for implemented parts.

## 01 · Separate source evidence from accounting

```mermaid
flowchart TD
    G["Seeded synthetic sources"] --> B["Bronze · immutable local batches"]
    B --> S["Silver · validate events"]
    D["Unique dimensions and policies"] --> S
    S --> Q["Duplicates and quarantine"]
    S --> L["Signed movement legs"]
    L --> A["Gold · daily balances"]
    D --> A
    A --> V["Reconcile staged version"]
    V --> P["Publish local version pointer"]
    P --> R["Spark SQL and teaching notebook"]
```

Keep original records for audit. Prefer typed Parquet for repeated analytical reads and Spark SQL for transparent aggregation. A single overwritten CSV would erase evidence needed for replay. Bound the day grid to eligible pairs to control growth. Restrict local Spark to small worker counts and keep credentials out of configuration.

## 02 · Resolve event identity before expanding transfers

```mermaid
flowchart TD
    I["Incoming batch"] --> H{"Known batch ID?"}
    H -->|yes| C["Verify digest · skip match or reject change"]
    H -->|no| V["Validate shape and keys"]
    V -->|invalid| Q["Quarantine with reason"]
    V -->|valid| E["Compare business payload by event ID"]
    E -->|identical repeat| U["Count duplicate"]
    E -->|conflict| Q
    E -->|unique| M["Create all legs together"]
    M --> F["Recompute from earliest affected event day"]
    F --> T["Check counts, transfers and daily balances"]
```

Use a globally unique event_id. Compare normalized business fields including event time but excluding ingestion time and batch metadata. For valid rows with identical payloads retain the earliest ingestion, breaking ties by batch ID and row position. If multiple valid payloads share one ID, quarantine the entire conflicting group and reverse previously accepted effects by rebuilding affected history. Reclassify previous duplicates too. Invalid source rows are rejected before this comparison. Retain all batches for repeatable decisions. A simple last-write-wins rule would let an accidental change silently alter stock.

A transfer of two units moves through Bronze as one record. Silver emits (A, −2) and (B, +2). Gold subtracts two at A and adds two at B on the same UTC day. Deduplicating by ID after expansion could discard one side.

## 03 · Publish only consistent snapshots

Use one writer, an immutable batch ledger and a staging directory on the same local filesystem as the published versions. Validate before replacing a small current pointer atomically where supported. Retain the prior pointer target for rollback. Fail closed if safe replacement is unavailable. Avoid in-place multi-file updates. Budget space for both versions and abandoned staging data.

On a cluster, distribute partitioned reads and shuffle work, measure executor memory and skew, coordinate writers and use transactional table snapshots or a catalog with concurrency control. Local rename semantics cannot be assumed on distributed object stores. These are design differences, not deployed services.

## 04 · Protect the shared branch

Read main, history, status and latest log first. Stop on COMPLETE, a duplicate slot or an active writer. Build on the observed parent. Check main before publishing each change and use a non-forced expected-head update. If it changes, stop and reconcile the new work. If a checkpoint disappears, inspect history and the last verified tree, compare files and rerun tests before proposing an additive repair. Never reset shared history.

## 05 · Generate stable occurrences before ingestion

A business event and a source occurrence have different keys. Generate non-tiny rows from a bounded Spark range. Each logical ID supplies deterministic hash inputs for the product, site, route, time, channel and quantity. Deliberately reuse IDs in selected positions to exercise duplicate and conflict handling. Compare the complete business payload in Silver. A generation hash is neither a business key nor an integrity check.

Use JSON lines for raw delivery to preserve a human-readable source, including null fields. Consumers need a completed manifest. Once a writer owns a new directory it writes all six tables and checks counts, then renames the readiness marker locally. Reject an existing directory even if incomplete. This protects the source while leaving the Bronze identity and replay policy to a separate step. Readers must not depend on Spark part names or row order.

A full product-by-site cross join is safe for these bounded synthetic assortments (at most 16,000 keys). Use a curated product-site relationship for a sparse or changing real assortment. Source sizing guards do not cover a long reporting calendar or repeated shuffles.

## 06 · Keep delivery identity separate from event identity

The generator publishes a complete bundle. Land the six source tables together, retain separate batch digests and expose one audited directory by local rename. Repackaging identical JSON lines into different parts does not create a new delivery. A changed line under the same key stops ingestion. Requiring the full bundle keeps the tiny example consistent across dimensions and events. Incremental consumers must apply individual event batches in order. A future stream of independent deliveries will need a shared batch registry across bundles.

Use disk-backed Spark persistence while comparing and writing the same input. The extra I/O and checksum verification favor correctness and replay diagnostics. The [Bronze guide](BRONZE.md) describes the audit and the limits of this single-machine design.

## 07 · Make classification and posting independently auditable

Validate lookup keys before attaching reference flags. A duplicate policy would multiply arrivals. An inner join would hide an unknown SKU. Use left joins and reconcile the count and distinct occurrence keys against the selected Bronze totals. Retain every outcome, including the original JSON for rejected rows. Compare valid payloads as typed structs across batches. Choosing one arbitrary event per ID would discard conflict evidence.

Construct transfer legs with a single array expansion, then match every leg back to its expected source or destination before export. A balanced pair with the wrong quantity still fails. Stage decisions, legs, policy keys and counts together. The [Silver guide](SILVER.md) explains the checks and why the full-history calculation is a reference for later incremental work.

## 08 · Report balances at the policy grain

A site with no movement still owns its stock. Aggregate signed legs by event date, SKU and warehouse, then join to the eligible pairs crossed with the requested UTC dates. A grid of all products and warehouses would invent ineligible pairs when an assortment becomes sparse. Carry pre-range history into the first opening without including it in the interval's activity. Bound the local calendar to 366 days and two million fact rows per request. These are conservative application limits and have not been benchmarked.

Use independent per-key and per-day reconciliation before publishing. A lost debit can cancel a lost credit in a network total. The [Gold guide](GOLD.md) covers the independent tests and analyst views. Each of the three tiny histories is rebuilt from the selected Bronze occurrences. This gives a reference for subsequent incremental equivalence tests. Do not infer incremental safety from full recalculations alone.

## 09 · Switch the batch ledger and balances together

A ledger updated before its data can make an interrupted batch appear complete. Updating the data first can count a retry twice. Store the ledger, source identity, quality metrics, decisions, signed movements and daily facts under the same version. A single local pointer selects them together. Use an advisory writer lock, validate every file and require the expected current ID when restoring the parent.

```mermaid
flowchart TD
    A["Lock writer and verify source"] --> B{"Batch in ledger?"}
    B -->|Yes| C["Keep current version"]
    B -->|No| D["Reclassify affected IDs"]
    D --> E["Find added and removed postings"]
    E --> F["Refresh affected daily balances"]
    F --> G{"Staged checks pass?"}
    G -->|No| H["Keep last good pointer"]
    G -->|Yes| I["Seal version and replace pointer"]
    I --> J["Readers see ledger and data together"]
```

The [history workflow](HISTORY.md) reuses decisions for unchanged IDs and daily facts outside the affected range. It still validates the full history and writes complete local versions. This deliberate storage cost supports audit and rollback. Partition-level updates and concurrent distributed writes would require a different publication design.
