# Trino connector

The connector uses the Flight server, client core, root build, Docker and CI from
`main` unchanged. Connector sources, tests, builds and launch files live here;
the pinned engine patch and runtime Dockerfile live in [trino-fork](../trino-fork/README.md).
Build and test with Java 21, Maven, Git and Python 3; use Linux/WSL for integration tests.

The [architecture overview](../docs/architecture/README.md#query-flow-in-trino)
follows `AVG` from Trino through Flight and back to the final aggregation.
For catalog setup and a first query, see the [Trino integration guide](../docs/integrations/trino.md).

## Build and verify

Run from the repository root:

```sh
bash flight-trino/scripts/build.sh build
bash flight-trino/scripts/build.sh check
```

`build` creates `flight-trino/target/trino-arrow-flight-1.0.0.zip` and the expanded
`flight-trino/target/trino-arrow-flight-1.0.0/arrow-flight/` plugin directory.
The module-local reactor builds the actual sibling sources from `main`; the root
reactor does not include Trino. `check` runs root compile/Checkstyle/SpotBugs/tests,
connector checks and unit tests, then patched-engine integration with the unchanged
Flight server. `integration` runs only the patched-engine scenarios. Extra Maven
arguments, such as `-o`, may follow the action. The source preparation step needs
network access to fetch the files pinned by `../trino-fork/BASE_SHA`.

## Server compatibility

Partial aggregation is disabled by default. On the patched engine enable it for
the query connection with `SET SESSION flight.partial_aggregation_pushdown = true`.

| Operation | Execution with the main server |
| --- | --- |
| COUNT of supported physical scalar columns | Flight partial states, native Trino final |
| Integer, decimal and DATE MIN/MAX, and floating MIN | Flight partial states, native Trino final |
| Floating SUM and integer or floating AVG | Flight partial states, native Trino final |
| Integer, Boolean and VARCHAR grouping keys | Supported with the preceding contracts |
| Integer SUM, decimal SUM/AVG and floating MAX | Trino |
| Supported DOUBLE expressions in SUM and Boolean masks on COUNT, SUM and AVG | Flight partial states, native Trino final |
| Standalone computed projections and unsupported aggregate expressions | Trino |
| CHAR/UUID/IP/interval and composite aggregate contracts | Trino |
| Additional grouping key types | Trino |

Any unsupported aggregate declines the complete partial request. The restored typed
expression renderer, logical type readers and engine bridge remain covered by unit
tests; they do not enable unavailable server extensions. Logical types may be created
by native Trino casts from readable physical columns. The connector does not add
logical metadata, binary catalog support or nested schema reconstruction to the server.
Nanosecond zoned timestamps are rejected to prevent silent precision loss.

Statistics use `arrowflight.table_statistics`, without planning execution tickets.
Filtered scans have unknown estimates and contradictory constraints have zero rows.
Automatic hash partitioning falls back to a single scan retaining every native Flight
endpoint. Explicit disjoint predicates and range bounds remain supported.

The connector can push supported conjuncts independently and keeps the remaining
expression in Trino. Expression pushdown includes physical column comparisons,
constant LIKE patterns, fixed positive-start SUBSTRING, and YEAR on DATE. For
join scans, it waits up to 250 ms for an early Trino dynamic filter and accepts
complete integral domains with up to 64 ranges per column. Trino continues to
evaluate the join. Set `flight.early_dynamic_filter` to `false` to skip this wait and
plan the scan without the early filter.

The worker can also attach complete discrete integral keys when it first opens
the Flight stream. `flight.late_in_filter` is enabled by default and sends up to
4,096 keys per column as an exact IN filter. `flight.late_bloom_filter` is opt-in
and sends between 4,097 and 65,536 keys per column in a compatible Bloom
directory. Both modes use the server-issued ticket and retain Trino's join
checks. The worker leaves the ticket as issued for a range, an incomplete
domain, a nullable key domain or a column outside the physical scan projection.

### Shared scalar counts

On the patched engine, `SET SESSION flight.scan_sharing = true` allows a
`CROSS JOIN` between two scalar `COUNT(*)` queries over the same raw Flight
table to scan once. Each count has its own mask and accepts every row where
that branch's predicate is true. Supported conditions are integral comparisons,
`IS NULL`, conjunctions and disjunctions. The rule skips distinct counts,
computed predicates and joins with a join condition.

### Complete grouped aggregation

Set `flight.complete-aggregation-table=test_schema.orders` in the catalog to
enable complete aggregation for a table grouped by physical columns with at
least one INTEGER or BIGINT key. For multiple keys the connector chooses the
integer column with the highest `separableGroups` above one. The query keeps
all grouping columns. Missing eligible ranges leave the merge in Trino.
Use a Flight server that enforces `complete_groups` and a published table whose
files are retained unchanged at their paths throughout planning and execution.
[Key selection and reproducible comparison](../docs/adr/0012-complete-group-endpoints.md#multi-column-grouping-experiment).

The connector supports `COUNT(*)`, `COUNT(column)` and the supported numeric
`MIN`, `MAX`, `SUM` and `AVG` inputs. For `AVG`, Flight returns `SUM` and
`COUNT(column)` for the whole group. The connector returns the final scalar
as `DOUBLE` or `REAL`, or NULL when the count is zero. `COUNT(column)` skips NULLs.

Trino evaluates integral `SUM` with its native BIGINT overflow checks.
An unsupported aggregate, unavailable grouping ranges or connector-level scan
partitioning also leaves aggregation in Trino. An accepted complete scan
reads the original Flight endpoints, and a read failure fails the query.

## Docker and launch

```sh
bash flight-trino/scripts/build.sh image
FLIGHT_DOCKER_NETWORK=arrowflight_default bash flight-trino/scripts/build.sh run
```

Start the main Flight stack with its own existing commands first. Set
`FLIGHT_DOCKER_NETWORK` to its actual Docker network (including when its project name
or network override differs). This Compose project joins that external network and
only manages the Trino container. It does not rebuild, restart or configure Flight.
`FLIGHT_HOST` defaults to `flight-server-1`, `FLIGHT_PORT` to `32010`, and
`FLIGHT_BEARER_TOKEN` to the existing local-development token. Set the token and
`FLIGHT_TLS_ENABLED` to match the server. `TRINO_HTTP_PORT` defaults to loopback port
`18080`; `TRINO_HEAP` defaults to `1G`. Advanced catalog properties can be supplied
by mounting a properties file and setting `FLIGHT_CATALOG_FILE` to its container path.

The image compiles the changed pinned Trino classes against stock 446 dependencies,
then overlays only those classes and their nested classes into the official runtime's
`trino-main` and `trino-spi` jars. Other engine classes and manifests remain unchanged.
The runtime uses Java 21. This avoids rebuilding unrelated Trino plugins and makes
the deployed patch identical to the classes used in patched-engine integration tests.
The connector plugin uses the unchanged client-core sources and the main Netty BOM;
the embedded-server integration profile aligns gRPC with the main server.

## Query

```sh
python3 -m pip install -r flight-trino/requirements.txt
bash flight-trino/scripts/build.sh query --execute 'SELECT count(*) FROM flight.test_schema.test_table'
bash flight-trino/scripts/build.sh query --partial-aggregation --execute 'SELECT count(*) FROM flight.test_schema.test_table'
```

The Python client uses `TRINO_HOST`, `TRINO_PORT` and `TRINO_USER`. It enables the
partial property on the same connection when requested. Run its tests with:

```sh
python3 -m unittest discover -s flight-trino/src/test/python
```

Stop only this Trino project with `bash flight-trino/scripts/build.sh down`.
