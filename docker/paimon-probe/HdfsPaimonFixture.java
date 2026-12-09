import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;

/** Writes the probe tables through the Paimon Java API directly into HDFS. */
final class HdfsPaimonFixture implements AutoCloseable {
    private static final Identifier ORDERS = Identifier.create("demo", "orders");
    private static final Identifier EMPTY = Identifier.create("demo", "empty_orders");

    private final Catalog catalog;

    /**
     * Opens the HDFS warehouse for the probe.
     *
     * @param warehouse qualified HDFS warehouse URI
     */
    HdfsPaimonFixture(String warehouse) {
        Options options = new Options();
        options.set("warehouse", warehouse);
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options, new Configuration()));
    }

    /**
     * Creates two tables and commits the initial orders.
     *
     * @throws Exception on catalog or write failure
     */
    void create() throws Exception {
        catalog.createDatabase("demo", false);
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("name", DataTypes.STRING())
                .column("price", DataTypes.BIGINT())
                .column("payload", DataTypes.VARBINARY(8))
                .column("recorded_at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
                .primaryKey("id")
                .option("bucket", "1")
                .option("file.format", "parquet")
                .build();
        catalog.createTable(ORDERS, schema, false);
        catalog.createTable(EMPTY, schema, false);
        write(catalog.getTable(ORDERS), order(1, "apple", 100), order(2, "banana", 200), order(3, "cherry", 300));
    }

    /**
     * Updates an existing key and adds the first row to the empty table.
     *
     * @throws Exception on catalog or write failure
     */
    void changeTables() throws Exception {
        write(catalog.getTable(ORDERS), order(2, "banana", 250));
        write(catalog.getTable(EMPTY), order(4, "date", 400));
    }

    /**
     * Builds one order row.
     *
     * @param id order identifier
     * @param name item name
     * @param price order price
     * @return Paimon row
     */
    private static GenericRow order(long id, String name, long price) {
        return GenericRow.of(id, BinaryString.fromString(name), price,
                new byte[]{(byte) id}, Timestamp.fromEpochMillis(id * 1_000));
    }

    /**
     * Commits one batch of orders.
     *
     * @param table target Paimon table
     * @param rows orders to commit
     * @throws Exception on write or commit failure
     */
    private static void write(Table table, GenericRow... rows) throws Exception {
        BatchWriteBuilder batch = table.newBatchWriteBuilder();
        try (var writer = batch.newWrite(); var commit = batch.newCommit()) {
            for (GenericRow row : rows) {
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }

    @Override
    public void close() throws Exception {
        catalog.close();
    }
}
