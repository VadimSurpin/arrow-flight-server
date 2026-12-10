# Query Parquet through ArrowFlight

## Start with the sample table

From the repository root on Linux or WSL with JDK 21 and Maven installed, start one Flight server with the bundled Parquet table.

```bash
mvn -pl flight-server -am package -DskipTests
FLIGHT_ALLOW_INSECURE=true java \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  -jar flight-server/target/arrow-flight-server-1.0.0-shaded.jar \
  --data-dir "$PWD/flight-server/src/test/resources/test_db" \
  --localhost 127.0.0.1 --hosts 127.0.0.1 --port 32010
```

Leave the process running. The server discovers the directory `test_schema/test_table/` below the data root as the table `test_schema.test_table`. It advertises a plaintext Flight SQL endpoint on port 32010. This configuration is for an isolated development machine.

From a second terminal in the same checkout, send a SQL statement with the example client included in the server JAR.

```bash
java --add-opens=java.base/java.nio=ALL-UNNAMED \
  -cp flight-server/target/arrow-flight-server-1.0.0-shaded.jar \
  pro.surpin.data.arrowflight.debug.FlightSqlClientCLI \
  --host 127.0.0.1 --port 32010 --command Execute \
  --query 'SELECT count(*) FROM test_schema.test_table'
```

On this single node the result contains one positive count. To inspect the sample values, replace the query with `SELECT bool_col, bigint_col FROM test_schema.test_table`. Stop the foreground server with Ctrl+C.

## Use your own files

Point `--data-dir` at the directory **above the schemas**. For example, these two files form one table named `sales.orders`.

```text
warehouse/
  sales/
    orders/
      part-000.parquet
      part-001.parquet
```

Place Parquet files with compatible columns and types in the table directory before startup. Start the server with `--data-dir "$PWD/warehouse"` and query `SELECT count(*) FROM sales.orders`. The table stays in its original storage. On several nodes each assigned file must be readable at the advertised path. Use HDFS or mount the same dataset at the same path on each eligible node.

## Read the table from Spark

Use Spark 3.5 for Scala 2.12 with Java 21 for the connector. In another terminal, with the local sample server running, package the connector and load the shaded JAR.

```bash
mvn -pl flight-spark -am package -DskipTests
spark-shell --master 'local[2]' \
  --jars flight-spark/target/arrow-flight-spark-connector-1.0.0-shaded.jar
```

Paste this Scala expression in the shell. The Spark source requires a user and credential even for the local development example.

```scala
val rows = spark.read.format("flight").option("host", "127.0.0.1").option("port", "32010").option("user", "developer").option("bearerToken", "local-development").option("table", "test_schema.test_table").load()
rows.printSchema()
rows.select("bool_col", "bigint_col").show(5)
rows.groupBy("bool_col").count().show()
```

With a distributed Spark cluster, use a Flight hostname reachable from every executor. Run grouped queries in the SQL engine so it can merge contributions from all endpoints. A raw Flight SQL client that reads endpoint-local grouped results must implement that merge itself.

## Run Flight with HDFS

This example starts one combined DataNode/Flight/Spark worker, one NameNode and one Spark master with Docker Compose v2. Use a fresh project for the example. The root Compose file defaults to ten Flight hosts, so set the seed list to the one service you start. The Docker image includes the DuckDB HDFS extension.

```bash
export FLIGHT_HOSTS=flight-server-1
docker compose -p arrowflight up -d --build hdfs-namenode spark-master server-node-1
docker compose -p arrowflight exec hdfs-namenode hdfs dfsadmin -report
```

Wait until the report lists one live DataNode. Load the sample into the default HDFS data root, then create the readiness marker. The node starts its Flight service after it sees that marker.

```bash
docker compose -p arrowflight cp flight-server/src/test/resources/test_db/test_schema hdfs-namenode:/tmp/test_schema
docker compose -p arrowflight exec hdfs-namenode hdfs dfs -mkdir -p /bench
docker compose -p arrowflight exec hdfs-namenode hdfs dfs -put /tmp/test_schema /bench/
docker compose -p arrowflight exec hdfs-namenode hdfs dfs -ls /bench/test_schema/test_table
docker compose -p arrowflight exec hdfs-namenode hdfs dfs -touchz /bench/_READY
docker compose -p arrowflight ps
```

Once `server-node-1` is healthy, connect Trino on the `arrowflight_default` network and query the same sample table. For StarRocks, choose the JDBC adapter or the native catalog and follow its setup. [Trino setup and first query](../integrations/trino.md) · [StarRocks setup](../integrations/starrocks.md).

Stop Trino with its own `down` action, then run `docker compose -p arrowflight down` for the Flight stack. HDFS data persists in named volumes. On restart with the same project and volumes, skip the upload if the table and marker are already present.

## Diagnose a failed query

| Symptom | What to check |
| --- | --- |
| The server waits for peers | Compare the started Flight hosts with `--hosts` or `FLIGHT_HOSTS`. In Compose, inspect `docker compose -p arrowflight logs server-node-1` and check for the HDFS readiness marker. |
| A schema or table is missing | Check the data root, schema/table directory names, Parquet files and the server identity's read permission. In Trino use `SHOW SCHEMAS`, `SHOW TABLES` and `DESCRIBE` before querying columns. |
| Metadata succeeds but reading fails | Check that the worker can reach the address in each Flight endpoint and that the serving node can open its assigned file. Container hostnames must resolve from the client that redeems the ticket. |
| Authentication or certificate error | Match the client's TLS setting, trusted certificate and credential to the server's authentication provider. |
| The query still aggregates in Trino | Compare distributed plans in the same session and check every aggregate, grouping key and input type against the [catalog contracts](../integrations/trino-native.md). |

For a secured deployment configure the server's PEM certificate and key with `FLIGHT_TLS_CERT` and `FLIGHT_TLS_KEY`. For bearer authentication set `FLIGHT_BEARER_TOKEN` on the server and configure the corresponding token and TLS trust on each client. For individual identities and schema/table policies, use the Kerberos and Ranger instructions. [Authentication providers](../security/providers.md) · [Kerberos and Ranger](../security/kerberos-ranger.md).
