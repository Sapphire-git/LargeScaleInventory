# Does a popular SKU need salting?

**Keep the direct sum for this workload.** One SKU accounted for 6,548 of 10,889 movements (60.1%). Splitting each product into eight buckets produced the same 40 product totals but increased median elapsed time in both Spark configurations. With adaptive query execution (AQE) on, direct aggregation took 91.20 ms and the salted version took 123.01 ms. One of those four pairs went the other way.

## What the warehouse needs

Sum the signed change for each product across all warehouses. Transfers cancel across the network and a sale reduces on-hand stock. The business question stays the same in both plans. The [baseline](../src/inventory/skew.py) groups by SKU once. The alternative uses a deterministic bucket, pmod(xxhash64(event_id), 8), groups by SKU and bucket, then adds those subtotals by SKU. The two legs of one transfer share a bucket.

The two implementations agreed on column order, names, types, row counts and both directions of exceptAll under each AQE setting. Every timed output matched its warm-up reference. Both returned 40 rows and 10,674 total units, matching the end of the [reconciled history](run-006.md). The [negative test](../tests/spark/test_skew.py) checks that exchanging one SKU for a duplicate of another is detected even with the same count and grand total.

## Evidence from 19 December 2026

[Benchmark revision 6eae6fa1a](https://github.com/Sapphire-git/LargeScaleInventory/commit/6eae6fa1a1398af901e9127bf942ccd399ad1295) · [All 16 timed actions and task counts](skew-006/metrics.json) · [Runner](../scripts/skew.py)

Hosted Linux x86_64, AMD EPYC 9V74, nine visible CPUs, 9.73 GiB RAM (9.04 GiB available), 14.76 GiB free disk, CPython 3.12.16, OpenJDK 21.0.13.1, PySpark 4.0.1 in local[2], UTC, ANSI mode, four shuffle partitions. The small profile used seed 20261217. Both paths read the same version of the Silver legs after the January 10–12 backfill. Two Snappy Parquet files occupied 149,159 bytes. File sizes and the manifest digest can vary across regenerated versions.

The runner checked correctness, warmed each method once per mode, then ran four pairs per mode. Direct ran first in pairs 1 and 3. Salted ran first in 2 and 4. Each timed action collected all columns of the bounded 40-row result. Timing excludes DataFrame construction, plan rendering, setup and validation. There was no explicit cache. File and JVM warm-up effects can still influence measurements. AQE off was measured before on. Compare methods within each block. The two development runs to test instrumentation are excluded.

| AQE | Method and actual plan | Pair 1 ms | Pair 2 ms | Pair 3 ms | Pair 4 ms | Median ms |
|---|---|---:|---:|---:|---:|---:|
| Off | [Direct](skew-006/aqe-false-direct.txt) | 101.55 | 97.82 | 129.04 | 107.98 | 104.77 |
| Off | [Salted](skew-006/aqe-false-salted.txt) | 207.13 | 187.96 | 182.81 | 225.76 | 197.54 |
| On | [Direct](skew-006/aqe-true-direct.txt) | 92.28 | 89.79 | 90.12 | 147.57 | 91.20 |
| On | [Salted](skew-006/aqe-true-salted.txt) | 124.47 | 151.82 | 109.43 | 121.54 | 123.01 |

Task counters came from Spark events grouped by timed action. Counts below were constant across all four pairs per row. Writes and reads matched. Memory and disk spill were both zero for every timed action. The plan files show the first timed pair after execution, with local paths removed. The event logs stayed in temporary storage.

| AQE | Method | Jobs | Stages with tasks | Tasks | Shuffle records | Bytes written | Bytes read | Records read per task after each exchange |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Off | Direct | 1 | 2 | 6 | 80 | 1,663 | 1,663 | 22, 26, 12, 20 |
| Off | Salted | 1 | 3 | 10 | 783 | 12,912 | 12,912 | 164, 154, 146, 176 then 41, 44, 20, 38 |
| On | Direct | 2 | 2 | 3 | 80 | 1,663 | 1,663 | 80 |
| On | Salted | 3 | 3 | 4 | 680 | 10,691 | 10,691 | 640 then 40 |

## Read the plan before changing the key

If raw movements went directly to four hash partitions, their estimated sizes by SKU would be 1,175 / 7,913 / 638 / 1,163. Adding salt changes that estimate to 5,072 / 1,955 / 952 / 2,910. These numbers describe a hypothetical placement before combining rows. The actual shuffle was far smaller.

Read the direct plan from the Parquet scan up. Two scan tasks read SKU and delta. Each formed local partial sums for 40 products. Only 80 records crossed the exchange. The salted scan also needed event_id. Its first exchange moved 640 partial results and the second brought the buckets back together. With AQE enabled, Spark combined the small shuffle partitions, visible as coalesced AQEShuffleRead nodes.

Salting can spread a large group across workers, but this sum already combines locally. Here the extra key, wider scan and second exchange cost more in median time. This single-machine experiment cannot establish production throughput, statistical significance or a universal rule about salting.

## Reproduce from a clean checkout

Use [the locked environment](../docs/SETUP.md) and run from the project root in an activated terminal. The same command arguments work in PowerShell. Only Linux was tested. Skip creation of an already verified landing. Use fresh state and output directories for a new trial.

```sh
python scripts/check_env.py --spark
python scripts/generate.py --profile small --seed 20261217 --export
python scripts/ingest.py data/sources/small-20261217
python scripts/history.py data/history/small apply data/bronze/small-20261217 small-20261217 2026-01-01 2026-01-28
python scripts/history.py data/history/small backfill data/bronze/small-20261217 2026-01-10 2026-01-12
python scripts/history.py data/history/small verify data/bronze/small-20261217
python -m unittest discover -s tests/spark -p "test_skew.py" -v
python scripts/skew.py data/history/small data/skew-trial
```

Open data/skew-trial/metrics.json and the four formatted plans. Confirm both methods agree before discussing timing. Record your own Git revision and compare the number of exchanges and shuffle records. The command normally obtains the current Git SHA. This hosted run passed the verified upstream SHA explicitly because the connector and local review checkout have different commit identifiers for the same tree.

**Practice** · With AQE on, what share of the salted shuffle came from the first exchange? Why can reducing the largest raw hash partition still make the query slower?

**Solution** · The first exchange moved 640 of 680 records, about 94.1%. The direct sum already restricted the shuffle to 80 partials. More evenly spreading the original movements does little for that small shuffle and requires a second aggregation.
