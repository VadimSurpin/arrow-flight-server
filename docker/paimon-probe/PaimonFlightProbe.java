import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

/** Creates a Paimon fixture warehouse and verifies Flight SQL reads. */
public final class PaimonFlightProbe {

    /** Creates no instances of the probe. */
    private PaimonFlightProbe() {
    }

    /**
     * Creates the fixture warehouse and verifies Flight SQL queries.
     *
     * @param args warehouse path, Flight host, and Flight port
     * @throws Exception if fixture creation or any query check fails
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException(
                    "Usage: PaimonFlightProbe <warehousePath> <host> <port>");
        }
        String warehouse = args[0];
        String host = args[1];
        int port = Integer.parseInt(args[2]);

        try (BufferAllocator allocator = new RootAllocator();
                FlightSqlClient client = flightSqlClient(allocator, host, port)) {
            if (warehouse.startsWith("hdfs://")) {
                checkHdfs(client, warehouse);
            } else {
                createFixture(Path.of(warehouse));
                checkOrders(client);
            }
        }
        System.out.println("PASS Paimon Flight SQL probe");
    }

    /**
     * Verifies stable Flight tickets across commits in HDFS.
     *
     * @param client Flight SQL client
     * @param warehouse qualified HDFS warehouse URI
     * @throws Exception on fixture or query failure
     */
    private static void checkHdfs(FlightSqlClient client, String warehouse) throws Exception {
        try (HdfsPaimonFixture fixture = new HdfsPaimonFixture(warehouse)) {
            fixture.create();
            checkOrders(client);
            checkRows(client, "SELECT id FROM demo.orders WHERE name = 'banana' ORDER BY id", List.of(2L));
            checkBinary(client);

            String sum = "SELECT SUM(price) AS s FROM demo.orders";
            String countEmpty = "SELECT COUNT(*) AS c FROM demo.empty_orders";
            FlightInfo pinnedSum = client.execute(sum);
            FlightInfo pinnedEmpty = client.execute(countEmpty);
            fixture.changeTables();

            checkScalar(client, pinnedSum, "pinned orders snapshot", 600L);
            checkCount(client, sum, 650L);
            checkScalar(client, pinnedEmpty, "pinned empty table", 0L);
            checkCount(client, countEmpty, 1L);
        }
    }

    /**
     * Checks that an HDFS binary value survives the Arrow scan.
     *
     * @param client Flight SQL client
     * @throws Exception on query failure or unexpected value
     */
    private static void checkBinary(FlightSqlClient client) throws Exception {
        String sql = "SELECT payload FROM demo.orders WHERE id = 2 AND recorded_at IS NOT NULL";
        try (FlightStream stream = client.getStream(client.execute(sql).getEndpoints().getFirst().getTicket())) {
            if (!stream.next() || stream.getRoot().getRowCount() != 1) {
                throw new IllegalStateException(sql + ": expected one row");
            }
            VarBinaryVector payload = (VarBinaryVector) stream.getRoot().getVector("payload");
            if (!Arrays.equals(payload.get(0), new byte[]{2}) || stream.next()) {
                throw new IllegalStateException(sql + ": expected one payload with byte 2");
            }
        }
        System.out.println("PASS HDFS binary and timestamp columns");
    }

    /**
     * Checks rows and aggregates shared by both warehouse modes.
     *
     * @param client Flight SQL client
     * @throws Exception on query failure
     */
    private static void checkOrders(FlightSqlClient client) throws Exception {
        checkRows(client, "SELECT id FROM demo.orders ORDER BY id", List.of(1L, 2L, 3L));
        checkCount(client, "SELECT COUNT(*) AS c FROM demo.orders", 3L);
        checkCount(client, "SELECT SUM(price) AS s FROM demo.orders", 600L);
    }

    /**
     * Creates a small Paimon warehouse with one demo table.
     *
     * @param warehouse warehouse directory path
     * @throws Exception if the warehouse cannot be created
     */
    private static void createFixture(Path warehouse) throws Exception {
        Files.createDirectories(warehouse);
        Properties props = new Properties();
        String extension = System.getenv("PAIMON_EXTENSION");
        if (extension != null && !extension.isBlank()) {
            props.setProperty("allow_unsigned_extensions", "true");
        }
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:", props)) {
            loadPaimon(connection, extension);
            exec(connection, "ATTACH '" + warehouse.toAbsolutePath() + "' AS cat (TYPE paimon)");
            execIgnore(connection, "DROP TABLE cat.demo.orders");
            execIgnore(connection, "DROP SCHEMA cat.demo");
            exec(connection, "CREATE SCHEMA cat.demo");
            exec(connection,
                    "CREATE TABLE cat.demo.orders (id BIGINT, name VARCHAR, price BIGINT)");
            exec(connection,
                    "INSERT INTO cat.demo.orders VALUES (1,'apple',100),(2,'banana',200),(3,'cherry',300)");
        }
        System.out.println("Created Paimon fixture at " + warehouse.toAbsolutePath());
    }

    /**
     * Loads the DuckDB Paimon extension.
     *
     * @param connection DuckDB connection
     * @param extension optional local extension path
     * @throws SQLException if the extension cannot be loaded
     */
    private static void loadPaimon(Connection connection, String extension) throws SQLException {
        if (extension != null && !extension.isBlank()) {
            exec(connection, "LOAD '" + extension + "'");
            return;
        }
        try {
            exec(connection, "LOAD paimon");
        } catch (SQLException ignored) {
            exec(connection, "INSTALL paimon FROM community");
            exec(connection, "LOAD paimon");
        }
    }

    /**
     * Executes a SQL statement on a DuckDB connection.
     *
     * @param connection DuckDB connection
     * @param sql SQL statement
     * @throws SQLException if execution fails
     */
    private static void exec(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * Executes a SQL statement and ignores failures.
     *
     * @param connection DuckDB connection
     * @param sql SQL statement
     */
    private static void execIgnore(Connection connection, String sql) {
        try {
            exec(connection, sql);
        } catch (SQLException ignored) {
            // Fixture recreation may not have previous objects.
        }
    }

    /**
     * Creates a Flight SQL client for the target server.
     *
     * @param allocator Arrow buffer allocator
     * @param host server host
     * @param port server port
     * @return Flight SQL client
     */
    private static FlightSqlClient flightSqlClient(BufferAllocator allocator, String host, int port) {
        Location location = Location.forGrpcInsecure(host, port);
        return new FlightSqlClient(FlightClient.builder(allocator, location).build());
    }

    /**
     * Checks that a query returns the expected bigint row IDs.
     *
     * @param client Flight SQL client
     * @param sql SQL query
     * @param expected expected ID values in order
     * @throws Exception if the query fails or returns unexpected rows
     */
    private static void checkRows(FlightSqlClient client, String sql, List<Long> expected)
            throws Exception {
        List<Long> actual = new ArrayList<>();
        try (FlightStream stream = client.getStream(
                client.execute(sql).getEndpoints().get(0).getTicket())) {
            while (stream.next()) {
                VectorSchemaRoot root = stream.getRoot();
                BigIntVector id = (BigIntVector) root.getVector("id");
                for (int i = 0; i < root.getRowCount(); i++) {
                    actual.add(id.get(i));
                }
            }
        }
        if (!actual.equals(expected)) {
            throw new IllegalStateException(sql + ": expected " + expected + ", got " + actual);
        }
        System.out.println("PASS " + sql + " -> " + actual);
    }

    /**
     * Checks that a query returns one bigint value.
     *
     * @param client Flight SQL client
     * @param sql SQL query
     * @param expected expected value
     * @throws Exception if the query fails or returns an unexpected value
     */
    private static void checkCount(FlightSqlClient client, String sql, long expected)
            throws Exception {
        checkScalar(client, client.execute(sql), sql, expected);
    }

    /**
     * Checks that an already planned query returns exactly one numeric value.
     *
     * @param client Flight SQL client
     * @param info planned query
     * @param label description for the result
     * @param expected expected value
     * @throws Exception on query failure or unexpected result
     */
    private static void checkScalar(FlightSqlClient client, FlightInfo info, String label, long expected)
            throws Exception {
        try (FlightStream stream = client.getStream(info.getEndpoints().getFirst().getTicket())) {
            if (!stream.next() || stream.getRoot().getRowCount() != 1
                    || !matchesValue(stream.getRoot(), expected) || stream.next()) {
                throw new IllegalStateException(label + ": expected exactly one value equal to " + expected);
            }
        }
        System.out.println("PASS " + label + " -> " + expected);
    }

    /**
     * Compares a numeric aggregate with the expected value.
     *
     * @param root batch containing the aggregate
     * @param expected expected value
     * @return whether the batch contains the expected value
     */
    private static boolean matchesValue(VectorSchemaRoot root, long expected) {
        FieldVector value = root.getVector(0);
        return value.getObject(0) instanceof Number number
                && new java.math.BigDecimal(number.toString()).compareTo(java.math.BigDecimal.valueOf(expected)) == 0;
    }
}
