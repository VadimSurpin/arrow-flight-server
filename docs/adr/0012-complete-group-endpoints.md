# ADR 0012. Keep the Flight plan that guarantees complete groups

**Accepted.** Trino may remove the final merge only if each grouping key reaches exactly one endpoint. A table row count or a column's estimated range cannot establish that property.

For an explicitly configured immutable table grouped by one physical INTEGER or BIGINT column, the connector requests `complete_groups(key)`. The Flight planner uses file ranges to keep files that can share keys together. The connector checks the planned result schema and retains the returned endpoint addresses and tickets in the table handle. The split manager reads those splits. A second planning call could assign different files, and independent connector partitions could split a group.

Before accepting the optimization, the connector can decline it if the server cannot provide the plan. After acceptance, a stream failure fails the query. Published files must remain available with the same contents at their original paths throughout the query. This allows the stock complete-aggregation hook to return final values, including one weighted average per group. [Catalog settings and restrictions](../integrations/trino-native.md).
