# Spark connector statistics on TPC-H Q3

The 2026-12-15 comparison used `EXPLAIN COST` on TPC-H Q3 at SF0.1 with Spark 3.5.9, Java 21.0.13.1 and one local Flight server on WSL. Both Spark sessions used the same 18 Parquet files, query, projections and pushed predicates. CBO and join reordering were enabled, AQE was disabled and the broadcast threshold was 10 MiB.

| Scan | Flight statistics off | Flight statistics on |
|---|---|---|
| `customer` | `8.0 EiB` | `122.9 KiB`, 1,500 rows |
| `orders` | `8.0 EiB` | `2.6 MiB`, 72,900 rows |
| `lineitem` | `8.0 EiB` | `9.9 MiB`, 323,000 rows |

With Flight statistics disabled, Spark used its fallback size estimate and planned two `SortMergeJoin` operators. With statistics enabled, it chose two `BroadcastHashJoin` operators with `BuildLeft`. The join order stayed the same. In the first join, the estimated size of filtered `customer` was 122.9 KiB, below the 10 MiB broadcast threshold. These figures are optimizer estimates. [Plan with statistics off](q03-off.txt) · [Plan with statistics on](q03-on.txt)

The experiment builds a temporary copy of revision `1fc1cd69ac27d1962766b4795840358301e76b09` with the [statistics toggle](statistics-toggle.patch). The [test harness](SparkStatsExplainTest.java) collects the text of both plans. [Build and test output excerpt](verification.txt) · [Input checksums](data.sha256)

Run from the repository root with Java 21, Maven dependencies available in the local cache, and the original Parquet files under `target/stage23/data/tpchbench/`. An optional first argument specifies a different data root with the same files.

```bash
bash benchmarks/suites/runs/features/spark-stats-q03/reproduce.sh
```

The reproduced plans and full log go to `target/spark-stats-q03/reproduced/`.
