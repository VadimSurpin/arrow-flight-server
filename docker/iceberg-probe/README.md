# Iceberg reads on HDFS

### Flight SQL and opt-in configuration

Run from the repository root in Linux or WSL with Docker and Docker Compose v2. The first run builds the server image and downloads its dependencies. A dedicated Compose project runs HDFS and Flight and is removed when the command exits.

```bash
bash docker/iceberg-probe/run.sh --flight
```

Spark creates the Parquet control and the Iceberg fixture on HDFS. The client validates these results through Flight SQL.

| Check | Expected result |
| --- | --- |
| `SELECT id FROM control.orders` | `1, 2` in both modes |
| Iceberg table discovery with a warehouse | `iceberg.orders` is listed |
| `SELECT id FROM iceberg.orders` after a position delete | `1, 3` |
| `WHERE id > 1` before the equality delete | `3` |
| `COUNT(*)` on a table with no snapshot | `0` |
| Iceberg `ORDER BY id LIMIT 1` | `UNIMPLEMENTED` |
| Old ticket after the equality delete of `3` | `1, 3` |
| New ticket and count after the equality delete | `1`, count `1` |
| Iceberg table discovery after restarting with an empty warehouse | `iceberg.orders` is absent |

Each successful check prints `PASS`. Set `FLIGHT_RUNTIME_IMAGE` to reuse an existing server image containing the Iceberg Flight implementation and a compatible `hadoopfs` binary.

### Direct DuckDB JDBC probe

The JDBC probe uses the server image, its `hadoopfs` extension and the `DuckDbAdapter` connection setup. Spark writes a Parquet control file and an Iceberg v2 table to a disposable HDFS instance, then the JDBC probe reads those files directly. The run returns a nonzero status if setup, a query, or a comparison fails.

Run from the repository root with Docker and Docker Compose v2. The image build downloads the dependencies. DuckDB downloads its Iceberg extension on the first run.

```bash
bash docker/iceberg-probe/run.sh
```

The probe checks ordered IDs and `COUNT(*)` for each source.

| Source | Expected IDs | Count |
| --- | --- | --- |
| Plain Parquet on HDFS | `1, 2` | 2 |
| Initial Iceberg snapshot | `1, 2` | 2 |
| Snapshot after append | `1, 2, 3` | 3 |
| Snapshot after position delete | `1, 3` | 2 |

Spark verifies that the last commit produced a position delete file. The probe uses the metadata URI and snapshot ID captured after each commit, so the first snapshot is read after both subsequent commits. The output includes DuckDB versions, the HDFS extension path and the SQL under test.

If the Parquet control fails, check the recorded DuckDB version and the `hadoopfs` binary before diagnosing the Iceberg scan. The image builds the native extension against the DuckDB core version used by JDBC. To compare another locally built server image, set `FLIGHT_RUNTIME_IMAGE` to its tag when running the same probe.

### Spark-only run

Run the fixture with a Spark and Hadoop image. This mode checks the commits and position delete with Spark and prints the snapshot IDs and metadata paths. The JDBC checks run in the full probe.

```bash
bash docker/iceberg-probe/run.sh --spark-only
```

Remove the disposable containers and network when done.

```bash
docker compose -f docker/iceberg-probe/compose.yml down --volumes
# For the Spark-only run
docker compose -f docker/iceberg-probe/compose.yml -f docker/iceberg-probe/compose.spark.yml down --volumes
```
