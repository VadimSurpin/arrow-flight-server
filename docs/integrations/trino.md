# Query ArrowFlight from Trino

Use the `arrow_flight` connector with the supplied Trino 446 runtime. SQL clients connect to Trino over HTTP. Its coordinator discovers schemas and plans Flight endpoints, and its workers open Flight streams. Every worker must be able to resolve and reach the addresses Flight advertises.

## Start the catalog

Start the [HDFS example](../user_guides/querying-parquet.md#run-flight-with-hdfs) or use an existing Flight deployment on a Docker network. From the repository root, build and start Trino with Docker Compose v2.

```bash
bash flight-trino/scripts/build.sh image
FLIGHT_DOCKER_NETWORK=arrowflight_default bash flight-trino/scripts/build.sh run
```

Set `FLIGHT_DOCKER_NETWORK` to the actual network name. The bundled catalog uses `flight-server-1:32010` inside that network. Set `FLIGHT_HOST`, `FLIGHT_PORT`, `FLIGHT_TLS_ENABLED` and `FLIGHT_BEARER_TOKEN` before starting Trino to match another deployment. The container runs a coordinator that also executes tasks.

## Discover tables and read rows

In a Python 3 virtual environment, install the query client's dependency. These examples use the sample data from the HDFS guide.

```bash
python3 -m pip install -r flight-trino/requirements.txt
bash flight-trino/scripts/build.sh query --execute 'SHOW SCHEMAS FROM flight'
bash flight-trino/scripts/build.sh query --execute 'SHOW TABLES FROM flight.test_schema'
bash flight-trino/scripts/build.sh query --execute 'DESCRIBE flight.test_schema.test_table'
bash flight-trino/scripts/build.sh query --execute 'SELECT bool_col, count(*) FROM flight.test_schema.test_table GROUP BY bool_col'
```

The client connects to localhost port 18080. Set `TRINO_HOST`, `TRINO_PORT` and `TRINO_USER` for another coordinator. If you change the published port with `TRINO_HTTP_PORT`, set `TRINO_PORT` to match. Stop this Trino service with `bash flight-trino/scripts/build.sh down`.

[Catalog properties, types and pushdown](trino-native.md) · [Engine patch, build and verification](trino-fork-notes.md)
