package pro.surpin.data.arrowflight.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import pro.surpin.data.arrowflight.client.spark.FlightSessionCatalog;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Measures the same TPC-H queries over Flight and direct Parquet in local Spark. */
@Tag("perf")
@EnabledIfEnvironmentVariable(named = "PERF_OUTPUT", matches = ".+")
class SparkTpchPerfTest {
    private static final int WARMUPS = 2;
    private static final int REPETITIONS = 7;

    /**
     * Checks every materialized result and records elapsed times after warmup.
     *
     * @throws Exception if the server, Spark or report writer fails
     */
    @Test
    void benchmarkQueries() throws Exception {
        Path data = Path.of(System.getenv("PERF_DATA"));
        Path queries = Path.of(System.getenv("PERF_QUERIES"));
        Map<String, Object> timings = new LinkedHashMap<>();
        try (TestFlightServerHelper server = TestFlightServerHelper.builder()
                .dataDir(data.toString()).start();
             SparkSession spark = SparkSession.builder()
                     .appName("SparkTpchPerf").master("local[2]")
                     .config("spark.ui.enabled", "false")
                     .config("spark.driver.bindAddress", "127.0.0.1")
                     .config("spark.sql.ansi.enabled", "true")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.sql.catalog.spark_catalog", FlightSessionCatalog.class.getName())
                     .getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            SparkSession direct = spark.newSession();
            for (String table : List.of("lineitem", "part")) {
                spark.read().format("flight")
                        .option("host", "localhost")
                        .option("port", String.valueOf(server.location.getUri().getPort()))
                        .option("user", "test").option("password", "test")
                        .option("table", "tpch." + table)
                        .load().createOrReplaceTempView(table);
                direct.read().parquet(data.resolve("tpch").resolve(table).toString())
                        .createOrReplaceTempView(table);
            }
            for (String name : List.of("q01", "q06", "q14")) {
                String sql = Files.readString(queries.resolve(name + ".sql"));
                List<Double> flightTimes = new ArrayList<>();
                List<Double> directTimes = new ArrayList<>();
                for (int i = -WARMUPS; i < REPETITIONS; i++) {
                    List<Row> expected = measure(direct, sql, directTimes, i >= 0);
                    List<Row> actual = measure(spark, sql, flightTimes, i >= 0);
                    assertFalse(expected.isEmpty(), name);
                    assertEquals(expected, actual, name);
                }
                timings.put(name, Map.of("flight", flightTimes, "direct", directTimes));
            }
        }
        new ObjectMapper().writeValue(Path.of(System.getenv("PERF_OUTPUT")).toFile(), Map.of(
                "scale_factor", Double.parseDouble(System.getenv("BENCHMARK_SCALE_FACTOR")),
                "warmups", WARMUPS, "repetitions", REPETITIONS, "queries", timings));
    }

    /**
     * Times planning and collection while keeping result checks outside the timer.
     *
     * @param session Spark session with the desired table views
     * @param sql SQL text of the benchmark query
     * @param samples elapsed times in milliseconds
     * @param record whether warmup has finished
     * @return all query rows
     */
    private static List<Row> measure(SparkSession session, String sql, List<Double> samples, boolean record) {
        long start = System.nanoTime();
        List<Row> rows = session.sql(sql).collectAsList();
        if (record) {
            samples.add((System.nanoTime() - start) / 1_000_000.0);
        }
        return rows;
    }
}
