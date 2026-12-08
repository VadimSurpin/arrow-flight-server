# Trino and Flight partial aggregation

[Query flow diagram (Excalidraw, Russian labels)](./trino-flight-partial-aggregation.excalidraw)

This walkthrough uses patched Trino with partial aggregation pushdown enabled. The example assumes `x` is a `DOUBLE` column in `flight.sales.orders`.

```sql
SET SESSION flight.partial_aggregation_pushdown = true;
SELECT AVG(x) FROM flight.sales.orders;
```

## 1. Trino parses the query

The client sends the SQL to the Trino coordinator. The coordinator parses it and asks the Flight connector for metadata about the table in the `flight` catalog. [FlightMetadata.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/metadata/FlightMetadata.java#L94)

## 2. The connector fetches table metadata

The connector asks Flight for the list of schemas. It caches the tables and their column types by schema name. On a cache miss, it fetches that schema's tables from Flight. Trino uses the metadata to resolve the table and check that `x` is a `DOUBLE`. [FlightMetadata.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/metadata/FlightMetadata.java#L466)

1. **`GetFlightInfo`.** The connector sends the `GetTables` command for `sales` to the configured Flight node. The server returns the Arrow response schema and one endpoint. The endpoint holds the address of that same node and a ticket containing the command and its parameters.
2. **`DoGet`.** The connector sends the ticket to the same node. The node returns the matching table names and their column schemas, derived from Parquet. The connector uses the same two calls for `GetDbSchemas` to read the list of schemas. [CoreFlightService.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/client/CoreFlightService.java#L54) · [FlightSqlProducer.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/adapters/FlightSqlProducer.java#L574)

## 3. Trino pushes part of the aggregation into Flight

During planning, the Trino patch calls `applyPartialAggregation` on the connector. The connector checks the aggregate and its input type. For this supported `AVG(x)` on a `DOUBLE` column, the plan changes so that Flight computes `SUM(x)` and `COUNT(x)` for each part. Trino keeps the final aggregation in its plan. [Trino patch](../../trino-fork/flight-connector.patch) · [FlightMetadata.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/metadata/FlightMetadata.java#L282) · [AggregateSpec.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/metadata/AggregateSpec.java#L222)

## 4. Flight assigns files and issues tickets

The connector builds SQL with `SUM(x)` and `COUNT(x)` over `sales.orders` and sends it via **`GetFlightInfo`**. On the receiving node, `MetadataService` determines the names and Arrow types of the output columns. The sum is a 64-bit floating-point value and the count is a signed 64-bit integer. [FlightSqlProducer.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/adapters/FlightSqlProducer.java#L394) · [MetadataService.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/services/MetadataService.java#L438)

`QueryPlanner` is a Java class in `flight-server`. Every Flight process creates its own instance. The Trino catalog's `flight.host` setting selects the node that receives `GetFlightInfo`. In the bundled Compose setup, that defaults to `flight-server-1`. The receiving node's planner handles this request. [ServerModule.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/ServerModule.java#L235) · [Trino entrypoint](../../flight-trino/docker/entrypoint.sh#L25)

The planner assigns each whole Parquet file to a Flight node for reading. For example, node A can read `a.parquet` and `b.parquet`, while node B reads `c.parquet`. The files stay in HDFS. Each Flight node publishes an inventory of files with a block on its host to Hazelcast. The planner uses those inventories and node load to make the assignments. [ParquetAdapter.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/adapters/ParquetAdapter.java#L641) · [QueryPlanner.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/services/QueryPlanner.java#L372)

`FlightInfo` contains the Arrow schema and the endpoints. Each endpoint contains a Flight address and a signed ticket with the SQL and the assigned file paths. The connector turns each endpoint into **one Trino split**, an address and ticket for one part of the read. Two endpoints yield two splits. A Flight node can serve multiple splits. The Trino coordinator assigns the splits to tasks. [QueryPlanner.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/services/QueryPlanner.java#L553) · [FlightSplitManager.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/read/FlightSplitManager.java#L70)

The bundled Compose file declares one `trino` service, which runs one container by default. Its entrypoint sets `coordinator=true` and `node-scheduler.include-coordinator=true`, so that instance coordinates the query and runs its tasks. [compose.yaml](../../flight-trino/compose.yaml#L2) · [entrypoint.sh](../../flight-trino/docker/entrypoint.sh#L9)

## 5. Flight computes a sum and count for each split

For each split, the connector opens a separate **`DoGet`** stream to the Flight address in the split. The receiving node verifies the ticket and passes its SQL and file paths to the execution service. DuckDB reads those files and computes `SUM(x)` and `COUNT(x)`. Flight sends both values in an Arrow batch. [CoreFlightService.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/client/CoreFlightService.java#L173) · [FlightSqlProducer.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/adapters/FlightSqlProducer.java#L217) · [ExecutionService.java](../../flight-server/src/main/java/pro/surpin/data/arrowflight/server/services/ExecutionService.java#L177)

## 6. Trino computes the final average

Inside Trino, `FlightPageSource` reads the two Arrow columns and builds the intermediate state for `AVG`. Trino's `FINAL` aggregation adds the partial sums and divides by the total count of non-null values of `x`. If that count is zero, the result is `NULL`. Trino returns the final result to the client. [FlightPageSource.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/read/FlightPageSource.java#L79) · [FlightAggregationStates.java](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/read/FlightAggregationStates.java)
