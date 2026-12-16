# ADR 0012. Keep the Flight plan that guarantees complete groups

**Accepted.** Trino may remove the final merge only if each grouping key reaches exactly one endpoint. A table row count or a column's estimated range cannot establish that property.

For an explicitly configured immutable table, the connector requests `complete_groups(key)` on one physical INTEGER or BIGINT grouping column. Keeping equal values of one column together also keeps every equal tuple together. For example, `GROUP BY product_id, customer_id` can use `complete_groups(customer_id)` while retaining both columns in the projection and grouping clause.

A single grouping column goes directly to Flight planning. For multiple columns, the connector requests statistics for all eligible keys together and selects the largest `separableGroups` above one, breaking ties in query order. If no key qualifies, Trino retains the aggregation. Statistics only select a candidate. The server must enforce the hint and return a compatible plan.

The Flight planner uses file ranges to keep files that can share keys together. The connector checks the planned result schema and retains the returned endpoint addresses and tickets in the table handle. The split manager reads those splits. A second planning call could assign different files, and independent connector partitions could split a group.

Before accepting the optimization, the connector can decline it if the server cannot provide the plan. After acceptance, a stream failure fails the query. Published files must remain available with the same contents at their original paths throughout the query. This allows the stock complete-aggregation hook to return final values, including one weighted average per group. [Catalog settings and restrictions](../integrations/trino-native.md).

## Multi-column grouping experiment

The test `comparesMultiKeyAggregationModes` uses one Flight server and a Trino 446 coordinator that also runs tasks. Six Parquet files contain 10,000 rows each. Both products occur in every file. Each pair of files covers the same 40 customers, with disjoint customer ranges between pairs.

```sql
SELECT product_id, customer_id, count(*), avg(price)
FROM test_schema.multi_key
GROUP BY product_id, customer_id
ORDER BY product_id, customer_id
```

The connector selects `complete_groups(customer_id)` and reads three endpoints. The test compares ordered rows and Trino types, checks the plan with and without server acceptance, and verifies the input row count in each mode. The rejected plan uses a simulated Flight planning error.

Run from the repository root with Java 21 and the Maven wrapper in Linux or WSL.

```sh
python3 trino-fork/prepare-tests.py
./mvnw -f flight-trino/reactor/pom.xml -pl :arrow-flight-trino-connector -am \
  -Pintegration,patched-trino test -DexcludedGroups= -Dgroups=integration \
  '-Dtest=TrinoPartialAggregationIntegrationTest#comparesMultiKeyAggregationModes' \
  -Dflight.groups.repetitions=6 -Dsurefire.failIfNoSpecifiedTests=false
```

Each mode gets one warm-up, then six measured runs in rotating order. Trino reports elapsed query time and physical input. The connector counts Arrow vector buffer bytes, excluding Flight framing and transport overhead. Timings are local observations and include planning. They should be remeasured on the target cluster.

Local verification run on 2026-12-16 with Java 21 and Trino 446 under WSL.

| Mode | Input rows | Arrow bytes | Six elapsed times (ms) | Median (ms) |
| --- | ---: | ---: | --- | ---: |
| native | 60,000 | 1,222,500 | 320, 306, 233, 230, 281, 226 | 257 |
| partial | 480 | 17,580 | 368, 253, 216, 222, 211, 254 | 237.5 |
| complete | 240 | 8,790 | 249, 198, 170, 146, 147, 150 | 160 |

Both pushdown modes returned the same 240 groups as native Trino. Complete grouping halved the input rows and Arrow bytes compared with partial aggregation. The reduction depends on how often keys repeat across files. The first local run had the same row and byte counts with medians of 397.5 ms, 375 ms and 258.5 ms for native, partial and complete execution respectively. The difference between runs illustrates the variability of local timings.
