package pro.surpin.data.arrowflight.trino;

import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.config.FlightPartitioning;
import pro.surpin.data.arrowflight.trino.metadata.FlightMetadata;
import pro.surpin.data.arrowflight.trino.metadata.FlightTransactionHandle;
import pro.surpin.data.arrowflight.trino.read.FlightPageSourceProvider;
import pro.surpin.data.arrowflight.trino.read.FlightSplitManager;

import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.transaction.IsolationLevel;

import java.util.Objects;
import java.util.List;
import io.trino.spi.session.PropertyMetadata;

/** Read-only Trino connector backed by an Arrow Flight SQL server. */
public final class FlightConnector implements Connector {
    private final FlightService service;
    private final String columnQuote;
    private final FlightPartitioning partitioning;
    private final String completeAggregationTable;
    private final io.trino.spi.type.TypeManager typeManager;

    /**
     * Creates a connector.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote used in generated SQL
     */
    public FlightConnector(FlightService service, String columnQuote) {
        this(service, columnQuote, FlightPartitioning.NONE);
    }

    /**
     * Creates a connector with optional read partitioning.
     * @param service Flight server access
     * @param columnQuote identifier quote
     * @param partitioning read partition settings
     */
    public FlightConnector(FlightService service, String columnQuote, FlightPartitioning partitioning) {
        this(service, columnQuote, partitioning, null);
    }

    /**
     * Creates a connector with native logical type resolution.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote
     * @param partitioning read partition settings
     * @param typeManager engine type manager, or null for SPI types only
     */
    public FlightConnector(FlightService service, String columnQuote, FlightPartitioning partitioning,
                           io.trino.spi.type.TypeManager typeManager) {
        this(service, columnQuote, partitioning, typeManager, "");
    }

    /**
     * Creates a connector with optional complete aggregation for a published immutable table.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote used in generated SQL
     * @param partitioning read partition settings
     * @param typeManager engine type manager, or null for SPI types only
     * @param completeAggregationTable qualified remote table name, or empty to disable
     */
    public FlightConnector(FlightService service, String columnQuote, FlightPartitioning partitioning,
                           io.trino.spi.type.TypeManager typeManager, String completeAggregationTable) {
        this.service = Objects.requireNonNull(service, "service");
        this.columnQuote = Objects.requireNonNull(columnQuote, "columnQuote");
        this.partitioning = Objects.requireNonNull(partitioning, "partitioning");
        this.typeManager = typeManager;
        this.completeAggregationTable = completeAggregationTable;
    }

    @Override
    public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly,
                                                       boolean autoCommit) {
        return FlightTransactionHandle.INSTANCE;
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transaction) {
        return new FlightMetadata(service, columnQuote, typeManager, partitioning, completeAggregationTable);
    }

    @Override
    public ConnectorSplitManager getSplitManager() {
        return new FlightSplitManager(service, columnQuote, partitioning);
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties() {
        return List.of(PropertyMetadata.booleanProperty("partial_aggregation_pushdown",
                        "Push supported partial aggregate states into Flight", false, false),
                PropertyMetadata.booleanProperty("early_dynamic_filter",
                        "Apply join keys when planning Flight endpoints", true, false),
                PropertyMetadata.booleanProperty("late_in_filter",
                        "Send complete discrete join keys when opening a Flight scan", true, false),
                PropertyMetadata.booleanProperty("late_bloom_filter",
                        "Send larger complete join key sets as Flight Bloom directories", false, false),
                PropertyMetadata.booleanProperty("topn_pushdown",
                        "Evaluate supported partial Top-N in Flight", true, false),
                PropertyMetadata.booleanProperty("scan_sharing",
                        "Share a Flight scan between compatible scalar count branches", false, false));
    }

    @Override
    public ConnectorPageSourceProvider getPageSourceProvider() {
        return new FlightPageSourceProvider(service);
    }

    @Override
    public void shutdown() {
        service.close();
    }
}
