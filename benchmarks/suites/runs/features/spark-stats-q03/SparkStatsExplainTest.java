package pro.surpin.data.arrowflight.server;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Captures the cost plans of the same Flight-backed query in two Spark sessions. */
@Tag("integration")
class SparkStatsExplainTest {
    private static final String STATISTICS_ENABLED = "spark.flight.statistics.enabled";

    @Test
    void captureCostPlans() throws Exception {
        Path output = Path.of(System.getProperty("spark.stats.output"));
        String query = Files.readString(output.resolve("q03.sql"));

        try (TestFlightServerHelper server = TestFlightServerHelper.builder()
                .dataDir(System.getProperty("spark.stats.dataDir"))
                .start()) {
            SparkSession spark = SparkSession.builder()
                    .appName("Flight statistics TPC-H Q3")
                    .master("local[2]")
                    .config("spark.ui.enabled", "false")
                    .config("spark.driver.bindAddress", "127.0.0.1")
                    .config("spark.driver.host", "127.0.0.1")
                    .config("spark.sql.cbo.enabled", "true")
                    .config("spark.sql.cbo.planStats.enabled", "true")
                    .config("spark.sql.cbo.joinReorder.enabled", "true")
                    .config("spark.sql.adaptive.enabled", "false")
                    .config("spark.sql.ansi.enabled", "true")
                    .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
                    .config("spark.sql.shuffle.partitions", "4")
                    .config("spark.sql.warehouse.dir", output.resolve("warehouse").toUri().toString())
                    .config("spark.flight.retainPushedFilters", "false")
                    .getOrCreate();
            try {
                spark.sparkContext().setLogLevel("WARN");
                int port = server.location.getUri().getPort();
                Files.writeString(output.resolve("q03-off.txt"), explain(spark.newSession(), port, query, false));
                Files.writeString(output.resolve("q03-on.txt"), explain(spark.newSession(), port, query, true));
            } finally {
                spark.stop();
            }
        }
    }

    /**
     * Registers the same Flight relations and collects only Spark's EXPLAIN output.
     *
     * @param session fresh Spark SQL session
     * @param port Flight server port
     * @param query TPC-H Q3 SQL
     * @param statisticsEnabled whether the connector reports scan statistics
     * @return the cost plan
     */
    private static String explain(SparkSession session, int port, String query, boolean statisticsEnabled) {
        session.conf().set(STATISTICS_ENABLED, Boolean.toString(statisticsEnabled));
        SparkSession.setActiveSession(session);
        try {
            for (String table : List.of("customer", "orders", "lineitem")) {
                session.read().format("flight")
                        .option("host", "localhost")
                        .option("port", Integer.toString(port))
                        .option("user", "test")
                        .option("password", "test")
                        .option("table", "tpchbench." + table)
                        .load()
                        .createOrReplaceTempView(table);
            }

            String plan = session.sql("EXPLAIN COST " + query).collectAsList().stream()
                    .map(SparkStatsExplainTest::text)
                    .collect(Collectors.joining("\n", "", "\n"));
            assertTrue(plan.contains("== Optimized Logical Plan =="), plan);
            assertTrue(plan.contains("== Physical Plan =="), plan);
            for (String table : List.of("customer", "orders", "lineitem")) {
                assertTrue(plan.lines().anyMatch(line -> line.contains("BatchScan")
                        && line.contains("tpchbench." + table)), plan);
            }
            return plan;
        } finally {
            SparkSession.clearActiveSession();
        }
    }

    /**
     * Extracts the textual plan from a result row.
     *
     * @param row EXPLAIN COST row
     * @return plan text
     */
    private static String text(Row row) {
        return row.getString(0);
    }
}
