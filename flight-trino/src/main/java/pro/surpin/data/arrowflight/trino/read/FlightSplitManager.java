package pro.surpin.data.arrowflight.trino.read;

import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.config.FlightPartitioning;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;
import pro.surpin.data.arrowflight.trino.metadata.FlightTableHandle;
import pro.surpin.data.arrowflight.trino.pushdown.FlightQueries;

import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.StandardTypes;

import java.util.List;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.arrow.vector.types.pojo.Schema;

/** Plans the scan query on the Flight server and turns each endpoint into a split. */
public final class FlightSplitManager implements ConnectorSplitManager {
    private static final long DYNAMIC_FILTER_WAIT_MS = 250;
    private static final int MAX_DYNAMIC_RANGES = 64;
    private static final Set<String> DYNAMIC_KEY_TYPES = Set.of(
            StandardTypes.TINYINT, StandardTypes.SMALLINT, StandardTypes.INTEGER, StandardTypes.BIGINT);
    private final FlightService service;
    private final String columnQuote;
    private final FlightPartitioning partitioning;

    /**
     * Creates a split manager.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote
     */
    public FlightSplitManager(FlightService service, String columnQuote) {
        this(service, columnQuote, FlightPartitioning.NONE);
    }

    /**
     * Creates a split manager with optional table partitioning.
     * @param service Flight server access
     * @param columnQuote identifier quote
     * @param partitioning read partition settings
     */
    public FlightSplitManager(FlightService service, String columnQuote, FlightPartitioning partitioning) {
        this.service = service;
        this.columnQuote = columnQuote;
        this.partitioning = partitioning;
    }

    @Override
    public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction, ConnectorSession session,
                                          ConnectorTableHandle table, DynamicFilter dynamicFilter,
                                          Constraint constraint) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (handle.completeSplits().isPresent()) {
            return new FixedSplitSource(handle.completeSplits().orElseThrow());
        }
        if (handle.hasAggregation() || handle.hasRowLimit() || handle.constraint().isNone()
                || session != null && Boolean.FALSE.equals(session.getProperty("early_dynamic_filter", Boolean.class))) {
            return plan(handle);
        }
        if (dynamicFilter.isAwaitable() && !dynamicFilter.isComplete()) {
            return new WaitingSplitSource(dynamicFilter, () -> plan(withDynamicFilter(handle, dynamicFilter)));
        }
        return plan(withDynamicFilter(handle, dynamicFilter));
    }

    /**
     * Adds a complete, bounded filter over physical integral scan columns.
     *
     * @param handle original scan
     * @param filter native Trino dynamic filter
     * @return scan with a safe additional restriction
     */
    private static FlightTableHandle withDynamicFilter(FlightTableHandle handle, DynamicFilter filter) {
        if (!filter.isComplete()) {
            return handle;
        }
        TupleDomain<ColumnHandle> predicate = filter.getCurrentPredicate();
        if (predicate.isNone()) {
            return handle.withConstraint(TupleDomain.none());
        }
        Map<ColumnHandle, Domain> keys = new LinkedHashMap<>();
        predicate.getDomains().orElseThrow().forEach((key, domain) -> {
            if (key instanceof FlightColumnHandle column && column.expression() == null
                    && column.type().equals(domain.getType())
                    && DYNAMIC_KEY_TYPES.contains(column.type().getTypeSignature().getBase())
                    && !domain.getValues().isAll()
                    && domain.getValues().getRanges().getRangeCount() <= MAX_DYNAMIC_RANGES) {
                keys.put(key, domain);
            }
        });
        return handle.withConstraint(handle.constraint().intersect(TupleDomain.withColumnDomains(keys)));
    }

    /**
     * Requests endpoints after the scan constraints are final.
     *
     * @param handle scan to plan
     * @return the planned splits
     */
    private ConnectorSplitSource plan(FlightTableHandle handle) {
        if (handle.constraint().isNone() || handle.scanLimit().filter(limit -> limit == 0).isPresent()
                || handle.topN().filter(topN -> topN.limit() == 0).isPresent()) {
            return emptyInput(handle);
        }
        List<String> queries = List.of(FlightQueries.select(handle, columnQuote));
        if (partitioning.appliesTo(handle.remoteSchema(), handle.remoteTable())) {
            Schema schema = service.listTables(handle.remoteSchema()).get(handle.remoteTable());
            if (schema == null) {
                throw new IllegalArgumentException("Partitioned table no longer exists: " + partitioning.table());
            }
            queries = partitioning.predicates(schema, columnQuote).stream()
                    .map(predicate -> FlightQueries.select(handle, columnQuote, predicate)).toList();
        }
        List<FlightSplit> splits = new ArrayList<>();
        for (String query : queries) {
            splits.addAll(FlightSplit.fromPlan(service.plan(query)));
        }
        return splits.isEmpty() ? emptyInput(handle) : new FixedSplitSource(splits);
    }

    /** Waits for Trino's join keys without blocking the split scheduler. */
    private static final class WaitingSplitSource implements ConnectorSplitSource {
        private final DynamicFilter filter;
        private final Supplier<ConnectorSplitSource> planner;
        private final CompletableFuture<Void> deadline = new CompletableFuture<>();
        private ConnectorSplitSource delegate;
        private boolean closed;

        /**
         * Starts a bounded wait for this scan.
         *
         * @param filter engine-provided dynamic filter
         * @param planner plan supplier invoked only when split retrieval starts
         */
        private WaitingSplitSource(DynamicFilter filter, Supplier<ConnectorSplitSource> planner) {
            this.filter = filter;
            this.planner = planner;
            CompletableFuture.delayedExecutor(DYNAMIC_FILTER_WAIT_MS, TimeUnit.MILLISECONDS)
                    .execute(() -> deadline.complete(null));
        }

        @Override
        public synchronized CompletableFuture<ConnectorSplitBatch> getNextBatch(int maxSize) {
            if (closed) {
                return CompletableFuture.completedFuture(new ConnectorSplitBatch(List.of(), true));
            }
            if (delegate == null && filter.isAwaitable() && !filter.isComplete() && !deadline.isDone()) {
                CompletableFuture<?> unblocked = filter.isBlocked();
                if (!unblocked.isDone()) {
                    return CompletableFuture.anyOf(unblocked, deadline)
                            .thenApply(ignored -> new ConnectorSplitBatch(List.of(), isFinished()));
                }
            }
            if (delegate == null) {
                delegate = planner.get();
            }
            return delegate.getNextBatch(maxSize);
        }

        @Override
        public synchronized boolean isFinished() {
            return closed || delegate != null && delegate.isFinished();
        }

        @Override
        public synchronized void close() {
            closed = true;
            deadline.complete(null);
            if (delegate != null) {
                delegate.close();
            }
        }
    }

    /**
     * Supplies default states for an empty global aggregation.
     *
     * @param handle scan handle
     * @return split source for empty input
     */
    private static ConnectorSplitSource emptyInput(FlightTableHandle handle) {
        if (handle.aggregation().isPresent() && handle.aggregation().orElseThrow().groupingColumns().isEmpty()) {
            return new FixedSplitSource(List.of(FlightSplit.emptyAggregate()));
        }
        return FixedSplitSource.emptySplitSource();
    }
}
