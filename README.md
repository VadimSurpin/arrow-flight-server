# ArrowFlight

ArrowFlight lets Spark, Trino and StarRocks query Parquet files in HDFS or on a local filesystem. Flight assigns files to servers, DuckDB executes supported operations, and clients receive Arrow batches.

## Local quick start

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

The development endpoint is `grpc+tcp://127.0.0.1:32010` and the sample table is `test_schema.test_table`. [Run your first query and connect your own data](docs/user_guides/querying-parquet.md).

[Architecture](docs/architecture/README.md) · [Trino](docs/integrations/trino.md) · [StarRocks](docs/integrations/starrocks.md) · [Roadmap](docs/roadmap/README.md)
