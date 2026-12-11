package pro.surpin.data.arrowflight.trino;

import pro.surpin.data.arrowflight.server.TestFlightServerHelper;

import io.trino.Session;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.file.Path;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises real Trino SQL planning and distributed reads against a Parquet Flight server. */
@Tag("integration")
class TrinoFlightIntegrationTest {
    private static TestFlightServerHelper flight;
    private static DistributedQueryRunner trino;
    @org.junit.jupiter.api.io.TempDir
    private static Path data;

    /**
     * Starts the Flight server and a local Trino coordinator with one worker.
     *
     * @throws Exception if either service cannot start
     */
    @BeforeAll
    static void startServices() throws Exception {
        Path original = Path.of("../flight-server/src/test/resources/test_db").toAbsolutePath().normalize();
        try (var paths = Files.walk(original)) {
            for (Path path : paths.toList()) {
                Path target = data.resolve(original.relativize(path));
                if (Files.isDirectory(path)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(path, target);
                }
            }
        }
        Path nested = Files.createDirectories(data.resolve("test_schema/partitioned_table")).resolve("part.parquet");
        try (var connection = DriverManager.getConnection("jdbc:duckdb:"); var statement = connection.createStatement()) {
            statement.execute("""
                    COPY (SELECT * FROM (VALUES
                      (-5, 'first'), (5, ''), (15, NULL), (NULL, 'last')
                    ) t(id, label)) TO '
                    """.stripTrailing() + nested.toString().replace("'", "''") + "' (FORMAT PARQUET)");
            Path orders = Files.createDirectories(data.resolve("test_schema/topn_orders"));
            List<String> rows = List.of("(1, 90.01, 'yes'), (2, NULL, 'no'), (3, 15, 'yes')",
                    "(4, 90.01, 'yes'), (5, 95, 'no'), (6, 15, 'yes')", "(7, NULL, 'yes'), (8, 8, 'no')");
            for (int i = 0; i < rows.size(); i++) {
                String path = orders.resolve("part-" + i + ".parquet").toString().replace("'", "''");
                statement.execute("COPY (SELECT id::BIGINT id, total::DECIMAL(19,2) total, label FROM (VALUES "
                        + rows.get(i) + ") t(id, total, label)) TO '" + path + "' (FORMAT PARQUET)");
            }
            if (Boolean.getBoolean("flight.topn.benchmark")) {
                writeTopNBenchmarkData(statement);
            }
        }
        flight = TestFlightServerHelper.builder()
                .dataDir(data.toString())
                .maxEndpointsPerServer(3)
                .start();
        trino = DistributedQueryRunner.builder(testSessionBuilder()
                        .setCatalog("flight").setSchema("test_schema").build())
                .setWorkerCount(1)
                .setCoordinatorProperties(Map.of("node-scheduler.include-coordinator", "false"))
                .build();
        trino.installPlugin(new FlightPlugin());
        Map<String, String> connection = Map.of(
                "flight.host", "localhost",
                "flight.port", String.valueOf(flight.location.getUri().getPort()),
                "flight.bearer-token", "integration-test",
                "flight.max-retries", "0");
        trino.createCatalog("flight", "arrow_flight", connection);
        for (String mode : List.of("range", "hash", "explicit")) {
            Map<String, String> properties = new HashMap<>(connection);
            properties.put("flight.partition.table", "test_schema.partitioned_table");
            properties.put("flight.partition.size", "3");
            if (mode.equals("explicit")) {
                properties.put("flight.partition.predicates", "id < 10 OR id IS NULL;id >= 10");
            } else {
                properties.put("flight.partition.by-column", "id");
                if (mode.equals("range")) {
                    properties.put("flight.partition.lower-bound", "0");
                    properties.put("flight.partition.upper-bound", "10");
                }
            }
            trino.createCatalog("flight_" + mode, "arrow_flight", properties);
        }
    }

    /**
     * Writes identical data in layouts that produce one and three endpoint tickets.
     *
     * @param statement DuckDB statement used to write the fixture
     * @throws Exception if a fixture cannot be written
     */
    private static void writeTopNBenchmarkData(java.sql.Statement statement) throws Exception {
        int rows = 60_000;
        for (int count : List.of(1, 3)) {
            Path table = Files.createDirectories(data.resolve("test_schema/topn_benchmark_" + count));
            for (int part = 0; part < count; part++) {
                String path = table.resolve("part-" + part + ".parquet").toString().replace("'", "''");
                statement.execute("COPY (SELECT id, ((id * 4813) % 1517)::DECIMAL(19,2) AS total"
                        + " FROM range(" + part * rows / count + ", " + (part + 1) * rows / count
                        + ") t(id)) TO '" + path + "' (FORMAT PARQUET)");
            }
        }
    }

    /**
     * Closes both services even when a test or setup failed.
     *
     * @throws Exception if service shutdown fails
     */
    @AfterAll
    static void stopServices() throws Exception {
        try {
            if (trino != null) {
                trino.close();
            }
        } finally {
            if (flight != null) {
                flight.close();
            }
        }
    }

    /** Checks Flight metadata through Trino SQL statements. */
    @Test
    void exposesSchemasTablesAndColumns() {
        assertTrue(trino.execute("SHOW SCHEMAS FROM flight").getOnlyColumnAsSet().contains("test_schema"));
        assertTrue(trino.execute("SHOW TABLES FROM flight.test_schema")
                .getOnlyColumnAsSet().contains("test_table"));
        MaterializedResult columns = trino.execute("DESCRIBE flight.test_schema.test_table");
        assertTrue(columns.getMaterializedRows().stream()
                .anyMatch(row -> row.getField(0).equals("id") && row.getField(1).equals("integer")));
    }

    /** Checks full scans, projection, filters, empty scans and Trino aggregation. */
    @Test
    void executesSqlOnWorker() {
        assertEquals(1000, trino.execute("SELECT * FROM test_table").getRowCount());
        assertEquals(1000L, trino.execute("SELECT count(*) FROM test_table").getOnlyValue());
        MaterializedResult filtered = trino.execute(
                "SELECT id, string_col FROM test_table WHERE id > 100 ORDER BY id");
        assertEquals(899, filtered.getRowCount());
        assertEquals(101, filtered.getMaterializedRows().getFirst().getField(0));
        assertEquals(0, trino.execute("SELECT id FROM test_table WHERE id < 0 AND id > 1000")
                .getRowCount());
        assertEquals(100L, trino.execute("SELECT count(*) FROM test_table WHERE tinyint_col = 0")
                .getOnlyValue());
    }

    /** Checks that Flight row estimates are available to the real optimizer. */
    @Test
    void reportsStatisticsAndExplainsQuery() {
        MaterializedResult stats = trino.execute("SHOW STATS FOR test_table");
        assertTrue(stats.getMaterializedRows().stream()
                .anyMatch(row -> row.getField(0) == null && Double.valueOf(1000).equals(row.getField(4))));
        String plan = (String) trino.execute("EXPLAIN SELECT id FROM test_table WHERE id > 100")
                .getOnlyValue();
        assertTrue(plan.contains("Scan"), plan);
        assertTrue(plan.contains("test_table"), plan);
    }

    /** Checks scalar projection and nulls through Parquet, Flight and a real Trino worker. */
    @Test
    void readsScalarTypesOnWorker() {
        MaterializedResult result = trino.execute("SELECT label FROM partitioned_table WHERE id = -5");
        assertEquals("first", result.getOnlyValue());
        assertEquals(1L, trino.execute("SELECT count(*) FROM partitioned_table WHERE label IS NULL").getOnlyValue());
        assertEquals("", trino.execute("SELECT label FROM partitioned_table WHERE id = 5").getOnlyValue());
    }

    /** Checks partitioned reads equal the baseline including nulls, outliers, filters and projections. */
    @Test
    void partitionedReadsPreserveResults() {
        for (String mode : List.of("range", "hash", "explicit")) {
            String table = "flight_" + mode + ".test_schema.partitioned_table";
            assertEquals(trino.execute("SELECT * FROM partitioned_table ORDER BY id NULLS LAST").getMaterializedRows(),
                    trino.execute("SELECT * FROM " + table + " ORDER BY id NULLS LAST").getMaterializedRows());
            assertEquals(4L, trino.execute("SELECT count(*) FROM " + table).getOnlyValue());
            assertEquals(trino.execute("SELECT label FROM partitioned_table WHERE id >= 5 ORDER BY id").getMaterializedRows(),
                    trino.execute("SELECT label FROM " + table + " WHERE id >= 5 ORDER BY id").getMaterializedRows());
            assertEquals(1000L, trino.execute("SELECT count(*) FROM flight_" + mode + ".test_schema.test_table").getOnlyValue());
        }
    }

    /** Checks the global limit over uneven splits and filters above and below a limit. */
    @Test
    void appliesGlobalLimitAcrossUnevenSplits() {
        String table = "flight_explicit.test_schema.partitioned_table";
        assertEquals(2, trino.execute("SELECT id FROM " + table + " LIMIT 2").getRowCount());
        assertEquals(4, trino.execute("SELECT id FROM " + table + " LIMIT 10").getRowCount());
        assertEquals(0, trino.execute("SELECT id FROM " + table + " LIMIT 0").getRowCount());
        assertEquals("last", trino.execute("SELECT label FROM " + table
                + " WHERE reverse(label) = 'tsal' LIMIT 1").getOnlyValue());
        assertEquals(0L, trino.execute("SELECT count(*) FROM (SELECT id FROM " + table
                + " WHERE id < 0 LIMIT 1) WHERE id > 0").getOnlyValue());
        assertEquals(2L, trino.execute("SELECT count(*) FROM (SELECT id FROM " + table
                + " LIMIT 2)").getOnlyValue());
    }

    /** Checks that Trino pushes the combined bound and applies the offset once across all splits. */
    @Test
    void appliesOffsetAfterCombiningEndpointResults() {
        Session enabled = trino.getDefaultSession();
        Session disabled = Session.builder(enabled).setSystemProperty("allow_pushdown_into_connectors", "false").build();
        String query = "SELECT id FROM topn_orders ORDER BY total DESC NULLS FIRST, id ASC OFFSET 3 LIMIT 2";
        assertEquals(trino.execute(disabled, query).getMaterializedRows(),
                trino.execute(enabled, query).getMaterializedRows());
        assertEquals(List.of(1L, 4L), trino.execute(enabled, query).getMaterializedRows()
                .stream().map(row -> row.getField(0)).toList());
        String plan = (String) trino.execute(enabled, "EXPLAIN " + query).getOnlyValue();
        assertTrue(plan.contains("FlightTopN[limit=5") && plan.contains("RowNumber"), plan);

        String unordered = "SELECT id FROM topn_orders OFFSET 3 LIMIT 2";
        assertEquals(2, trino.execute(enabled, unordered).getRowCount());
        String unorderedPlan = (String) trino.execute(enabled, "EXPLAIN " + unordered).getOnlyValue();
        assertTrue(unorderedPlan.contains("scanLimit=Optional[5]") && unorderedPlan.contains("RowNumber"), unorderedPlan);
        assertEquals(1, trino.execute(enabled, "SELECT id FROM topn_orders OFFSET 7 LIMIT 2").getRowCount());
        assertEquals(0, trino.execute(enabled, "SELECT id FROM topn_orders OFFSET 8 LIMIT 2").getRowCount());
        assertEquals(5, trino.execute(enabled, "SELECT id FROM topn_orders OFFSET 3").getRowCount());
    }

    /** Verifies partial Top-N across three real Arrow Flight streams and the retained global Top-N. */
    @Test
    void mergesEndpointTopNInTrino() throws Exception {
        Session enabled = trino.getDefaultSession();
        Session disabled = Session.builder(enabled).setCatalogSessionProperty("flight", "topn_pushdown", "false").build();
        String scan = "SELECT id, total FROM topn_orders";
        String ordered = " ORDER BY total DESC NULLS FIRST, id ASC LIMIT ";
        for (String query : List.of(scan + ordered + "4", scan + ordered + "20",
                scan + " ORDER BY total ASC NULLS LAST, id DESC NULLS FIRST LIMIT 4",
                scan + " WHERE id < 5" + ordered + "2",
                scan + " WHERE id < 0" + ordered + "2",
                scan + " WHERE reverse(label) = 'sey'" + ordered + "2",
                scan + " ORDER BY label, id LIMIT 2",
                "SELECT id, total FROM (" + scan + ordered + "4) WHERE id = 4 ORDER BY id")) {
            assertEquals(trino.execute(disabled, query).getMaterializedRows(),
                    trino.execute(enabled, query).getMaterializedRows(), query);
        }
        assertEquals(List.of(2L, 7L, 5L, 1L), trino.execute(enabled, scan + ordered + "4").getMaterializedRows()
                .stream().map(row -> row.getField(0)).toList());
        String plan = (String) trino.execute(enabled, "EXPLAIN " + scan + ordered + "4").getOnlyValue();
        assertTrue(plan.contains("TopN") && plan.contains("FlightTopN"), plan);
        for (String query : List.of(scan + " ORDER BY label, id LIMIT 2",
                scan + " WHERE reverse(label) = 'sey'" + ordered + "2")) {
            String fallbackPlan = (String) trino.execute(enabled, "EXPLAIN " + query).getOnlyValue();
            assertTrue(!fallbackPlan.contains("FlightTopN"), fallbackPlan);
        }

        String localSql = "/*+ flight_local_topn */ SELECT id, total FROM test_schema.topn_orders"
                + " ORDER BY total DESC NULLS FIRST, id ASC NULLS LAST LIMIT 1";
        var endpoints = flight.sqlClient().execute(localSql).getEndpoints();
        assertEquals(3, endpoints.size());
        for (var endpoint : endpoints) {
            try (var stream = flight.flightClient().getStream(endpoint.getTicket())) {
                assertTrue(stream.next());
                assertEquals(1, stream.getRoot().getRowCount());
                assertTrue(!stream.next());
            }
        }

        var sparseEndpoints = flight.sqlClient().execute(localSql.replace(" ORDER BY", " WHERE id = 5 ORDER BY"))
                .getEndpoints();
        assertEquals(3, sparseEndpoints.size());
        int populated = 0;
        for (var endpoint : sparseEndpoints) {
            try (var stream = flight.flightClient().getStream(endpoint.getTicket())) {
                if (stream.next()) {
                    populated += stream.getRoot().getRowCount();
                    assertTrue(!stream.next());
                }
            }
        }
        assertEquals(1, populated);
    }

    /** Reports Trino input, CPU, peak memory and elapsed time for equivalent queries with and without pushdown. */
    @Test
    @EnabledIfSystemProperty(named = "flight.topn.benchmark", matches = "true")
    void measuresEndpointTopN() {
        Session enabled = trino.getDefaultSession();
        Session disabled = Session.builder(enabled).setCatalogSessionProperty("flight", "topn_pushdown", "false").build();
        var manager = trino.getCoordinator().getQueryManager();
        for (int count : List.of(1, 3)) {
            for (int limit : List.of(10, 1000)) {
                String sql = "SELECT id, total FROM topn_benchmark_" + count + " ORDER BY total DESC, id LIMIT " + limit;
                for (int run = 0; run < 4; run++) {
                    var baseline = trino.execute(disabled, sql);
                    assertEquals(baseline.getMaterializedRows(), trino.execute(enabled, sql).getMaterializedRows());
                    var queries = manager.getQueries().stream().filter(query -> query.getQuery().equals(sql))
                            .sorted(java.util.Comparator.comparing(info -> info.getQueryId().toString())).toList();
                    for (int mode = 0; mode < 2; mode++) {
                        var stats = manager.getFullQueryInfo(queries.get(queries.size() - 2 + mode).getQueryId())
                                .getQueryStats();
                        assertEquals(mode == 0 ? 60_000 : (long) count * limit, stats.getPhysicalInputPositions());
                        if (run > 0) {
                            System.out.printf("topn_benchmark endpoints=%d limit=%d run=%d pushdown=%s rows=%d "
                                            + "input_bytes=%d elapsed_ms=%d cpu_ms=%d peak_bytes=%d%n",
                                    count, limit, run, mode == 1, stats.getPhysicalInputPositions(),
                                    stats.getPhysicalInputDataSize().toBytes(), stats.getElapsedTime().toMillis(),
                                    stats.getTotalCpuTime().toMillis(), stats.getPeakUserMemoryReservation().toBytes());
                        }
                    }
                }
            }
        }
    }
}
