# Paimon Flight SQL probe

Docker probe for reading Paimon over Flight SQL from a local filesystem or HDFS. It uses the shaded `flight-server` JAR, Java 21 and Hadoop. The HDFS run uses a separate NameNode, DataNode, Flight server and client. The client writes the fixture directly to HDFS through Apache Paimon.

## Run

From the repository root, with Java 21, Docker and Docker Compose v2.24.4 or newer:

```bash
# HDFS
bash docker/paimon-probe/run.sh --hdfs

# Local filesystem
bash docker/paimon-probe/run.sh
```

The script packages the server with Maven, builds the probe image and exits with the result of the probe container. Each HDFS run starts fresh test daemons. To point a deployed server at an existing warehouse, set `TABLE_FORMAT=paimon`, `FLIGHT_DATA_DIR=hdfs://namenode:8020/path/to/warehouse`, and the usual Hadoop client configuration. The server reads pinned Paimon snapshots with the Java API and streams Arrow batches into DuckDB.

## Faster Hadoop download

The image needs Hadoop client jars. Download order:

1. `docker/paimon-probe/.hadoop-cache/hadoop-*.tar.gz` if present (fastest, local cache).
2. `HADOOP_TARBALL_URL` build arg, if set.
3. Yandex Apache mirror, then dlcdn, then archive.apache.org.

Examples:

```bash
# Use a local tarball
mkdir -p docker/paimon-probe/.hadoop-cache
cp /path/to/hadoop-3.3.6.tar.gz docker/paimon-probe/.hadoop-cache/
bash docker/paimon-probe/run.sh

# Or override download URL
HADOOP_TARBALL_URL=https://mirror.example/hadoop-3.3.6.tar.gz \
  bash docker/paimon-probe/run.sh
```

## Checks

Both modes create a test warehouse and verify Flight SQL queries against `demo.orders`:

| Query | Expected |
| --- | --- |
| `SELECT id FROM demo.orders ORDER BY id` | `1, 2, 3` |
| `SELECT COUNT(*) AS c FROM demo.orders` | `3` |
| `SELECT SUM(price) AS s FROM demo.orders` | `600` |

The HDFS probe also checks a text filter, updates a primary-key row, and commits the first row to an empty table. Tickets issued before those commits still return the old sum (600) and the empty count (0). New tickets return 650 and 1.

## Cleanup

```bash
docker compose -p arrowflight-paimon-hdfs-probe \
  -f docker/paimon-probe/compose.yml -f docker/paimon-probe/compose.hdfs.yml down --volumes
docker compose -f docker/paimon-probe/compose.yml down --volumes
```
