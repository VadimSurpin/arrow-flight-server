package pro.surpin.data.arrowflight.server.adapters.paimon;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataField;
import pro.surpin.data.arrowflight.server.TableProvider;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Plans pinned reads from a Paimon filesystem catalog on HDFS. */
public final class HdfsPaimonTableProvider implements TableProvider {
    private final String warehouse;
    private final Configuration configuration;

    /**
     * Creates a provider using the server's Hadoop configuration.
     *
     * @param warehouse qualified warehouse URI
     * @param configuration Hadoop configuration
     */
    public HdfsPaimonTableProvider(String warehouse, Configuration configuration) {
        this.warehouse = warehouse;
        this.configuration = configuration;
    }

    @Override
    public TableScanPlan planScan(TableIdentifier identifier) throws IOException {
        Options options = new Options();
        options.set("warehouse", warehouse);
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options, configuration))) {
            FileStoreTable table = (FileStoreTable) catalog.getTable(
                    Identifier.create(identifier.schema(), identifier.table()));
            Snapshot snapshot = table.latestSnapshot().orElse(null);
            if (snapshot == null) {
                return new TableScanPlan(arrowSchema(table), new EmptyScan());
            }
            return new TableScanPlan(arrowSchema(pin(table, snapshot.id())),
                    new PaimonSnapshot(table.location().toUri(), snapshot.id()));
        } catch (Catalog.TableNotExistException e) {
            throw new NoSuchFileException(identifier.schema() + "." + identifier.table());
        } catch (Exception e) {
            throw new IOException("Unable to plan Paimon table " + identifier, e);
        }
    }

    @Override
    public Schema tableSchema(TableIdentifier identifier) throws IOException {
        return planScan(identifier).tableSchema();
    }

    /**
     * Opens the exact table version selected during planning.
     *
     * @param tableUri qualified table URI
     * @param snapshotId pinned snapshot identifier
     * @return pinned table
     */
    FileStoreTable openSnapshot(String tableUri, long snapshotId) {
        Options options = new Options().set(CoreOptions.PATH, tableUri);
        return pin(FileStoreTableFactory.create(CatalogContext.create(options, configuration)), snapshotId);
    }

    /**
     * Selects the full contents of a snapshot.
     *
     * @param table Paimon table
     * @param snapshotId pinned snapshot identifier
     * @return time-travel table
     */
    private static FileStoreTable pin(FileStoreTable table, long snapshotId) {
        return table.copy(Map.of("scan.mode", "from-snapshot-full", "scan.snapshot-id", Long.toString(snapshotId)));
    }

    /**
     * Converts a Paimon table schema to Arrow.
     *
     * @param table Paimon table
     * @return Arrow schema in source column order
     * @throws IOException if a column type is unsupported
     */
    private static Schema arrowSchema(FileStoreTable table) throws IOException {
        List<Field> fields = new ArrayList<>();
        for (DataField field : table.rowType().getFields()) {
            var type = PaimonSchemaParser.arrowType(field.type().copy(true).asSQLString(), field.name());
            fields.add(new Field(field.name(), new FieldType(field.type().isNullable(), type, null), null));
        }
        return new Schema(fields);
    }
}
