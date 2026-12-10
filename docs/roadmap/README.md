# ArrowFlight roadmap

ArrowFlight already serves Parquet from local storage and HDFS. Spark, StarRocks and Trino provide engine-specific read paths. Current development focuses on extending Trino where the native StarRocks connector and Flight already support the same semantics.

## Starting point

Trino reads projected and filtered data, requests table and column statistics and supports opt-in partial and complete grouped aggregation. The first Docker comparison at `89c7745f` covered one and two Flight processes on one host. Subsequent numeric work added exact decimal MIN/MAX and retained native evaluation for integral SUM and decimal SUM/AVG. [Current contracts](../integrations/trino-native.md) · [Runtime comparison](../integrations/trino-fork-notes.md).

## Next milestones

| Order | Work | Evidence needed to finish |
| --- | --- | --- |
| 1 | Resolve floating MAX and qualify another physical type for grouping or extrema. | Compare NaN, infinities, signed zero, NULL and empty input with native Trino on multiple endpoints. Record a counterexample for each declined operation. |
| 2 | Extend expression and predicate pushdown, starting with one typed arithmetic expression, then conditional expressions and aggregate filters. | Compare values, result types, overflow and null handling. Show the generated Flight SQL and the residual filter in Trino. |
| 3 | Use join keys to reduce reads. Start with bounded exact lists or ranges before considering runtime filters for larger key sets. | Show when the filter arrives relative to planning and opening the stream. Match the baseline result with missing, late and empty filters. |
| 4 | Share a scan between compatible aggregate branches. | Establish compatible filters, input layout and state types. Demonstrate one physical read and identical results for both branches. |
| 5 | Measure on multiple machines and compare execution modes on representative datasets. | Publish revisions, topology, file layout, results, Trino input rows/bytes and repeated timings with pushdown on and off. |

Correctness gates apply to each milestone. An operation that changes native results or error behavior stays in its SQL engine. Cross-engine measurements can reuse the [benchmark suites](../../benchmarks/suites/README.md) and [dataset generators](../../benchmarks/datasets/README.md). Range-partitioned join pushdown has a separate [proposed design](../adr/0010-range-partitioned-join-pushdown.md).
