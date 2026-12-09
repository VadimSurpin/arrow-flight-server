import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.hadoop.HadoopCatalog;

/** Checks Iceberg and directory-based Parquet through a running Flight SQL server. */
public final class IcebergFlightProbe {
    private static final String ICEBERG = "SELECT id FROM iceberg.orders";
    private static final String PARQUET = "SELECT id FROM control.orders";
    private static final CallOption TIMEOUT = CallOptions.timeout(45, TimeUnit.SECONDS);

    private IcebergFlightProbe() {
    }

    /**
     * Runs the Flight checks with the Iceberg catalog enabled or disabled.
     *
     * @param args server host and optional fixture warehouse
     * @throws Exception if a fixture operation or query fails
     */
    public static void main(String[] args) throws Exception {
        try (var allocator = new RootAllocator();
                var sql = new FlightSqlClient(FlightClient.builder(allocator,
                        Location.forGrpcInsecure(args[0], 32010)).build())) {
            expectRows(sql, sql.execute(PARQUET, TIMEOUT), List.of(1L, 2L), "Parquet on HDFS");
            if (args.length == 1) {
                expectTable(sql, false);
                return;
            }
            expectTable(sql, true);
            FlightInfo pinned = sql.execute(ICEBERG, TIMEOUT);
            expectRows(sql, pinned, List.of(1L, 3L), "Iceberg position delete");
            expectRows(sql, sql.execute(ICEBERG + " WHERE id > 1", TIMEOUT), List.of(3L), "Iceberg WHERE");
            expectRows(sql, sql.execute("SELECT COUNT(*) FROM iceberg.empty_orders", TIMEOUT),
                    List.of(0L), "empty Iceberg table");
            expectUnsupported(sql, ICEBERG + " ORDER BY id LIMIT 1");

            try (var catalog = new HadoopCatalog(new Configuration(), args[1])) {
                commitEqualityDelete(catalog.loadTable(TableIdentifier.of("sales", "orders")));
            }
            expectRows(sql, pinned, List.of(1L, 3L), "old Flight ticket after a new commit");
            expectRows(sql, sql.execute(ICEBERG, TIMEOUT), List.of(1L), "Iceberg equality delete");
            expectRows(sql, sql.execute("SELECT COUNT(*) FROM iceberg.orders", TIMEOUT),
                    List.of(1L), "Iceberg COUNT after deletes");
        }
    }

    /**
     * Verifies the catalog is listed only when configured.
     *
     * @param sql Flight SQL client
     * @param expected whether the table should be listed
     * @throws Exception if table discovery fails
     */
    private static void expectTable(FlightSqlClient sql, boolean expected) throws Exception {
        var info = sql.getTables(null, "iceberg", "orders", null, false, TIMEOUT);
        boolean listed = false;
        for (var endpoint : info.getEndpoints()) {
            try (var stream = sql.getStream(endpoint.getTicket(), TIMEOUT)) {
                while (stream.next()) {
                    listed |= stream.getRoot().getRowCount() > 0;
                }
            }
        }
        if (listed != expected) {
            throw new IllegalStateException("Expected Iceberg table visibility " + expected + ", got " + listed);
        }
        System.out.println("PASS Iceberg catalog " + (expected ? "enabled" : "disabled"));
    }

    /**
     * Verifies unsupported clauses are rejected during planning.
     *
     * @param sql Flight SQL client
     * @param query SQL to reject
     */
    private static void expectUnsupported(FlightSqlClient sql, String query) {
        try {
            sql.execute(query, TIMEOUT);
        } catch (FlightRuntimeException e) {
            if (e.status().code() == FlightStatusCode.UNIMPLEMENTED) {
                System.out.println("PASS unsupported Iceberg SQL returns UNIMPLEMENTED");
                return;
            }
            throw e;
        }
        throw new IllegalStateException("Unsupported Iceberg SQL was accepted: " + query);
    }

    /**
     * Compares the values read through the Flight endpoints with the expected result.
     *
     * @param sql Flight SQL client
     * @param info Flight ticket and result schema
     * @param expected expected sorted values
     * @param label check description
     * @throws Exception if reading fails
     */
    private static void expectRows(FlightSqlClient sql, FlightInfo info, List<Long> expected, String label)
            throws Exception {
        List<Long> actual = new ArrayList<>();
        for (var endpoint : info.getEndpoints()) {
            try (var stream = sql.getStream(endpoint.getTicket(), TIMEOUT)) {
                while (stream.next()) {
                    BigIntVector ids = (BigIntVector) stream.getRoot().getVector(0);
                    for (int row = 0; row < stream.getRoot().getRowCount(); row++) {
                        actual.add(ids.get(row));
                    }
                }
            }
        }
        actual.sort(Long::compare);
        if (!expected.equals(actual)) {
            throw new IllegalStateException(label + " expected " + expected + ", got " + actual);
        }
        System.out.println("PASS " + label + " -> " + actual);
    }

    /**
     * Commits an equality delete for ID 3 on the existing fixture table.
     *
     * @param table Iceberg fixture table
     * @throws IOException if the delete file cannot be written
     */
    private static void commitEqualityDelete(Table table) throws IOException {
        var keys = table.schema().select("id");
        int id = keys.findField("id").fieldId();
        var output = table.io().newOutputFile(table.location() + "/data/eq-" + UUID.randomUUID() + ".parquet");
        var writer = new GenericAppenderFactory(table.schema(), table.spec(), new int[]{id}, keys, null)
                .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(output), FileFormat.PARQUET, null);
        try (writer) {
            writer.write(GenericRecord.create(keys).copy(Map.of("id", 3L)));
        }
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    }
}
