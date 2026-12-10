# Maintaining the Trino 446 patch

The versioned inputs are the [base commit](../../trino-fork/BASE_SHA), [unified patch](../../trino-fork/flight-connector.patch) and [runtime Dockerfile](../../trino-fork/Dockerfile). The connector uses a separate Maven reactor. Both the engine tests and the image compile changed classes from the pinned source. The image overlays those classes and their nested classes into the 446 SPI and main JARs.

| Area | Entry points | Responsibility |
| --- | --- | --- |
| SPI and metadata | ConnectorMetadata, MetadataManager, tracing wrappers | Offer and forward the optional partial-aggregation hook |
| Planner | PlanOptimizers, PushPartialAggregationIntoTableScan, ValidateAggregationsWithDefaultValues | Replace eligible scan inputs with intermediate states and preserve empty global aggregates |
| Connector | FlightMetadata, AggregateSpec, FlightQueries | Check the physical types and build the remote SQL |
| Worker | FlightPageSource, FlightAggregationStates | Convert Arrow batches into Trino pages and assemble native intermediate values |

The patch also contains a conditional-expression bridge gated by connector capability and a decimal-average carry correction. The Flight connector declines conditional projection on the current server. Decimal AVG uses native execution. [Why the patch is needed](../adr/0011-trino-partial-aggregation.md).

## Build and verification commands

Use Linux or WSL with JDK 21, Maven, Python 3 and Git. Source preparation fetches the pinned files on the first run. From the repository root choose the action for the change under investigation.

```bash
bash flight-trino/scripts/build.sh build
bash flight-trino/scripts/build.sh integration
bash flight-trino/scripts/build.sh check
python3 -m unittest discover -s flight-trino/src/test/python
```

`build` produces the plugin ZIP and expanded plugin under `flight-trino/target/`. `integration` prepares patched sources and exercises the connector against the engine and Flight server. `check` also runs the root and module checks. To inspect the patch in a full engine checkout, use the [pinned checkout instructions](../../trino-fork/README.md).

For a planner change, compare enabled and disabled plans and results with overlapping keys on several endpoints. Include empty global input, all-null groups and overflow. For an image change, exercise the packaged runtime as well. A previous single-host run at `89c7745f` used two Flight processes on six files: Trino read 600,000 ordinary rows, 480 partial rows or 240 complete groups for the same grouped query. This measures Trino input on that dataset.
