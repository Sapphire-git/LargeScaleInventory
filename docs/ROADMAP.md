# Delivery and acceptance

Each numbered row earns one point only when its whole check passes. Progress counts verified checks out of 20, not elapsed time or effort. Targets are December 2026. See [requirements](REQUIREMENTS.md) and [decisions](DECISIONS.md).

| ID | Phase | By | Evidence required |
|---|---|---|---|
| 01 | 1 | 19 | Requirements cover users, reporting grain, formulas, business limits and negative stock. Review against both days by hand. |
| 02 | 1 | 19 | Review mappings, types, both diagrams, architecture choices, risks and cluster differences. Trace one transfer to both keys. |
| 03 | 1 | 19 | Independent Python unit tests verify both days, transfer conservation, replay and historical correction against fixed answers. |
| 04 | 2 | 19 | Verify layout, ignore rules, isolated Python preflight and offline test command. |
| 05 | 2 | 19 | Install pinned dependencies in a clean environment and pass local Spark SQL and Parquet smoke tests offline. |
| 06 | 3 | 19 | Generate repeatable tiny input with UTC timestamps and stable IDs for baseline, replay and late batches. Check it against the independent example. |
| 07 | 3 | 19 | Generate all dimensions, policies, event types, controlled defects and skew with tested seed, size and resource controls across profiles. |
| 08 | 4 | 23 | Immutable Bronze retains original records, schema, batch lineage and audit counts. Replaying an identical batch adds nothing. Reject changed content under one batch ID. |
| 09 | 5 | 23 | Silver tests cover uniqueness, reference checks, invalid values, cross-batch duplicates, conflicting IDs, quarantine reasons and source count equality. |
| 10 | 5 | 23 | Prove every accepted transfer creates exactly two balanced legs together. Test invalid destinations and join cardinality. |
| 11 | 6 | 23 | Gold and Spark SQL pass daily balance, no-activity, trends, flags, reorder and excess tests. Reconcile keys and totals. |
| 12 | 7 | 25 | Actual Spark runs reproduce all mandatory checkpoints, including replay and late correction. Compare incremental and full outputs in both directions after backfill. |
| 13 | 7 | 25 | Simulate interruption, verify previous version remains readable, retry once, roll back and reconcile history. |
| 14 | 8 | 27 | Run controlled skew comparison with identical input, plans, repeated measurements, resource evidence and multiset equality. Publish exercise and solution. |
| 15 | 8 | 27 | Record join, AQE, storage, pruning, pushdown, cache and partition trade-offs from plans and measured trials. Explain jobs, stages and tasks. |
| 16 | 9 | 27 | Pass full unit, integration and end-to-end suites with schema, quality, logging, metrics and failure assertions. |
| 17 | 10 | 28 | Test local workflow dependencies, retry limits and failure propagation. Rehearse operations guide including cleanup and retention. |
| 18 | 11 | 28 | Review README, demo scripts (5 and 15 minutes), evidence-based resume points, interview guide and 14-day plan. |
| 19 | release | 29 | Rehearse from clean install through full small pipeline offline. Recheck reconciliation, recovery, benchmark evidence, links, paths and Git references. |
| 20 | release | 30 | Validate sole notebook via nbformat and Run All with nbclient or nbconvert in fresh disposable checkout and kernel on tiny. Verify release on main and deliver once. |

Keep blocked checks open. Work on independent preparation while dependencies are unavailable. Never promote a reference calculation to proof of Spark execution. Require all checks before marking COMPLETE. Report the release SHA outside the notebook.

## Performance experiment protocol for check 14

Freeze a generated snapshot, seed, hot SKU fraction, row count, input bytes and file count. Record hardware, runtime versions, revision, local threads, shuffle partitions and AQE setting. Isolate one variable per comparison. Use a deliberately concentrated SKU and compare SUM(delta) grouped by SKU against a two-stage sum grouped first by SKU and deterministic hash(event_id) modulo 8, then by SKU. A single hot SKU can still be cheap after map-side aggregation. Inspect the plan before attributing any slowdown to skew.

Save formatted plans and partition distributions. Warm up both paths, alternate order for at least three timed pairs and force all result columns through the same action. Report individual times and medians, available shuffle and spill metrics, regressions and missing instrumentation. Compare schema, counts and both directions of exceptAll before comparing speed. Repeat separately with AQE enabled. Keep raw event data local.
