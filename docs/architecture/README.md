# ArrowFlight architecture

ArrowFlight is a query layer over Parquet files in HDFS or on a local filesystem. Spark, Trino and StarRocks use their own connectors to plan reads and decide which SQL operations Flight can execute. Flight assigns input files to servers, DuckDB processes each assignment, and the servers stream results as Arrow batches over Flight SQL.

## Components

| Component | Responsibility |
| --- | --- |
| Parquet storage | Tables live under `dataDirectory/schema/table/`. The server uses Hadoop FileSystem to discover files and obtain HDFS block locations. |
| Flight server | `FlightSqlProducer` handles Flight SQL requests. `MetadataService` describes tables and result schemas. `QueryPlanner` assigns whole Parquet files to Flight endpoints. |
| Hazelcast | Shares Flight node membership, file inventories and load information. The planner uses these to prefer nodes with local HDFS blocks when possible. |
| DuckDB | Executes the supported SQL over the files in an endpoint's assignment. The execution service sends the result as Arrow record batches. |
| Connectors | Translate engine operations into supported Flight requests and convert the result into the engine's representation. Spark and Trino share the Java Flight client core. The native StarRocks backend reads Flight batches using its C++ path. |

## Query flow in Trino

The diagram shows patched Trino with partial aggregation enabled and Flight colocated with HDFS DataNodes.

![Trino query flow showing metadata discovery, Flight endpoint planning, Arrow batch reads and final aggregation in Trino](sql-query-presentation.png)

1. **Discover metadata.** The Trino coordinator resolves table and column names through the Flight catalog. For discovery requests such as `GetTables`, the connector uses `GetFlightInfo` to obtain a ticket and `DoGet` to read the metadata.
2. **Plan the read.** The connector sends the SQL it can push down to the configured Flight node in `GetFlightInfo`. That node returns the Arrow result schema and a list of endpoints. Each endpoint identifies where to read and supplies a ticket for that assignment. The connector turns each endpoint into a Trino split.
3. **Read and process the splits.** Trino assigns splits to tasks. A worker calls `DoGet` at each split's advertised address. The Flight server reads the assigned files and streams Arrow batches. The connector converts them into Trino pages. In the bundled Trino deployment, one process acts as coordinator and also runs tasks.
4. **Finish the query.** Trino runs the remaining operators. With partial aggregation, Flight returns components such as `SUM(x)` and `COUNT(x)` for each assignment. The connector assembles native intermediate states and Trino merges them to compute the final `AVG(x)`. The merge divides the sum across all splits by the total count of non-null values.

## Aggregation modes

| Mode | Work in Flight | Work in Trino |
| --- | --- | --- |
| Ordinary scan | Read rows with supported filters and projections. | Evaluate remaining operations and aggregate the rows. |
| Partial aggregation | Aggregate each endpoint's input. | Merge intermediate states across endpoints. This path uses the Trino 446 patch and a session setting. |
| Complete grouped aggregation | Keep files that can share a grouping key together using `complete_groups` and return complete groups. | Read the accepted endpoint list and expose final values. This path requires an explicitly configured immutable table and at least one eligible integer key among the grouping columns. |

[Trino catalog and supported operations](../integrations/trino-native.md) · [Why Trino needs a patch for partial aggregation](../adr/0011-trino-partial-aggregation.md) · [Why complete aggregation keeps its planned endpoints](../adr/0012-complete-group-endpoints.md).
