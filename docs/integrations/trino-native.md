# Trino Flight catalog

## Configure a catalog

The name of `etc/catalog/flight.properties` supplies the SQL catalog name (`flight`). The bundled image generates this file from its environment. A minimal file for the isolated plaintext Compose example is:

```properties
connector.name=arrow_flight
flight.host=flight-server-1
flight.port=32010
flight.bearer-token=local-development
flight.tls.enabled=false
```

To supply a custom file, save the properties as `flight-trino/flight.properties`. For example, append `flight.complete-aggregation-table=sales.orders` for an immutable published table. Save this override as `flight-trino/catalog.override.yaml`:

```yaml
services:
  trino:
    volumes:
      - ./flight.properties:/config/flight.properties:ro
    environment:
      FLIGHT_CATALOG_FILE: /config/flight.properties
```

From the repository root, apply the override with `docker compose -f flight-trino/compose.yaml -f flight-trino/catalog.override.yaml up -d trino`. The entrypoint copies the mounted file into the catalog directory when the container starts. Restart Trino after editing the properties.

A hosted deployment should configure TLS, certificate verification and matching credentials. The connector accepts one of a bearer token, a user/password pair or a Kerberos service principal. Credentials belong to the catalog connection. [Properties accepted by the connector](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/config/FlightConfig.java).

## Types and scan planning

`DESCRIBE flight.schema_name.table_name` shows Trino's view of the Arrow schema. Signed integer widths map to TINYINT through BIGINT, single and double precision to REAL and DOUBLE, UTF-8 to VARCHAR, and supported decimals to DECIMAL(p,s) up to precision 38. Compact decimal fields require precision and scale metadata. Zoned nanosecond timestamps are rejected to avoid precision loss. Reading a type and aggregating it have separate eligibility checks. [Arrow type mapping](../../flight-trino/src/main/java/pro/surpin/data/arrowflight/trino/type/ArrowTypes.java).

Column projection and supported filter domains reduce the Flight scan. Trino evaluates remaining predicates. Table statistics come from the separate `arrowflight.table_statistics` action. Use `SHOW STATS FOR flight.test_schema.test_table` to inspect estimates. A scan can produce several splits, one per planned endpoint, even with one Trino worker.

## Choose an aggregation mode

| Mode | Enable it | What Trino receives |
| --- | --- | --- |
| Ordinary scan | Default for an unconfigured table and session | Projected rows for Trino to aggregate |
| Partial | Patched runtime and session property below | Intermediate states. Trino merges all contributions for each group |
| Complete | Catalog property `flight.complete-aggregation-table=schema_name.table_name` | One result per group. The connector reads the accepted endpoint list |

In the same SQL connection, compare the distributed plan before and after enabling partial pushdown. The Python client also accepts `--partial-aggregation` for a single invocation.

```sql
EXPLAIN (TYPE DISTRIBUTED) SELECT count(*) FROM flight.test_schema.test_table;
SET SESSION flight.partial_aggregation_pushdown = true;
EXPLAIN (TYPE DISTRIBUTED) SELECT count(*) FROM flight.test_schema.test_table;
```

In an accepted partial plan, look for a final Trino aggregation above the state-producing scan. Supported partial grouping keys include integer, Boolean and VARCHAR columns. Complete mode requires a published immutable table, one or more supported physical grouping columns including at least one INTEGER or BIGINT key, no independent connector partitioning for that table and a server that enforces `complete_groups`. Enable it only while those files remain at their published paths.

| Aggregate on physical columns | Eligible inputs |
| --- | --- |
| COUNT | COUNT(*) and COUNT of supported integers, floating values, Boolean, VARCHAR, DECIMAL, DATE, timestamp or VARBINARY |
| MIN / MAX | Integers and decimals for both. REAL and DOUBLE for MIN |
| SUM | REAL and DOUBLE |
| AVG | Integers, REAL and DOUBLE. Flight supplies sum and non-null count |

Integer SUM, decimal SUM/AVG, floating MAX, computed inputs and aggregate masks run in Trino. One unsupported aggregate declines pushdown for the aggregate request. For example, adding integer SUM to a supported COUNT can bring both back into Trino. [Numeric decision](../adr/0013-trino-numeric-aggregates.md) · [Complete group decision](../adr/0012-complete-group-endpoints.md).
