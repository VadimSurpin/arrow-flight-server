package pro.surpin.data.arrowflight.trino.metadata;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import pro.surpin.data.arrowflight.trino.read.FlightSplit;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Flight table with the projection and filter pushed into its scan.
 *
 * @param schemaTableName Trino table name
 * @param remoteSchema schema name on the Flight server
 * @param remoteTable table name on the Flight server
 * @param constraint filter pushed into the scan
 * @param columns projected columns, or empty when every column is read
 * @param aggregation optional aggregate contracts
 * @param completeSplits planned endpoints returning final aggregate values
 * @param predicates additional SQL predicates validated by the connector
 * @param scanSharing whether the session permits sharing raw table scans
 */
public record FlightTableHandle(@JsonProperty("schemaTableName") SchemaTableName schemaTableName,
                                @JsonProperty("remoteSchema") String remoteSchema,
                                @JsonProperty("remoteTable") String remoteTable,
                                @JsonProperty("constraint") TupleDomain<ColumnHandle> constraint,
                                @JsonProperty("columns") Optional<List<FlightColumnHandle>> columns,
                                @JsonProperty("aggregation") Optional<FlightAggregation> aggregation,
                                @JsonProperty("completeSplits") Optional<List<FlightSplit>> completeSplits,
                                @JsonProperty("predicates") List<String> predicates,
                                @JsonProperty("scanSharing") boolean scanSharing)
        implements ConnectorTableHandle {
    /**
     * Validates the components.
     *
     * @param schemaTableName Trino table name
     * @param remoteSchema remote schema name
     * @param remoteTable remote table name
     * @param constraint pushed filter
     * @param columns projected columns
     * @param aggregation optional aggregate contracts
     * @param completeSplits planned endpoints returning final aggregate values
     * @param predicates additional SQL predicates
     * @param scanSharing whether the session permits sharing raw table scans
     */
    @JsonCreator
    public FlightTableHandle {
        Objects.requireNonNull(schemaTableName, "schemaTableName");
        Objects.requireNonNull(remoteSchema, "remoteSchema");
        Objects.requireNonNull(remoteTable, "remoteTable");
        Objects.requireNonNull(constraint, "constraint");
        columns = Objects.requireNonNull(columns, "columns").map(List::copyOf);
        aggregation = Objects.requireNonNull(aggregation, "aggregation");
        completeSplits = completeSplits == null ? Optional.empty() : completeSplits.map(List::copyOf);
        predicates = predicates == null ? List.of() : List.copyOf(predicates);
        if (completeSplits.isPresent() && columns.isEmpty()) {
            throw new IllegalArgumentException("Complete aggregation requires final output columns");
        }
    }

    /**
     * Enables the patched engine's conditional expression translation contract.
     *
     * @return whether CASE and COALESCE may be offered for projection
     */
    public boolean supportsConditionalExpressionPushdown() {
        return false;
    }

    /**
     * Creates a handle that scans the whole table.
     *
     * @param schemaTableName Trino table name
     * @param remoteSchema remote schema name
     * @param remoteTable remote table name
     * @return handle without pushdown
     */
    public static FlightTableHandle of(SchemaTableName schemaTableName, String remoteSchema, String remoteTable) {
        return new FlightTableHandle(schemaTableName, remoteSchema, remoteTable, TupleDomain.all(),
                Optional.empty(), Optional.empty(), Optional.empty(), List.of(), false);
    }

    /**
     * Enables sharing for a newly resolved table.
     *
     * @return handle with scan sharing enabled
     */
    public FlightTableHandle withScanSharing() {
        return new FlightTableHandle(schemaTableName, remoteSchema, remoteTable, constraint,
                columns, aggregation, completeSplits, predicates, true);
    }

    /**
     * Indicates whether the patched planner may combine this raw scan with another one.
     *
     * @return whether the session opted in and the connector has not rewritten the scan
     */
    public boolean supportsScanSharing() {
        return scanSharing && constraint.isAll() && columns.isEmpty() && predicates.isEmpty() && !hasAggregation();
    }

    /**
     * Returns a copy with another filter.
     *
     * @param newConstraint filter
     * @return new handle
     */
    public FlightTableHandle withConstraint(TupleDomain<ColumnHandle> newConstraint) {
        return withPredicates(newConstraint, predicates);
    }

    /**
     * Returns a copy with the complete pushed filter.
     *
     * @param domain pushed column domains
     * @param expressions pushed SQL conjuncts
     * @return new table handle
     */
    public FlightTableHandle withPredicates(TupleDomain<ColumnHandle> domain, List<String> expressions) {
        return new FlightTableHandle(schemaTableName, remoteSchema, remoteTable, domain,
                columns, aggregation, completeSplits, expressions, scanSharing);
    }

    /**
     * Returns a copy with another projection.
     *
     * @param newColumns projected columns
     * @return new handle
     */
    public FlightTableHandle withColumns(List<FlightColumnHandle> newColumns) {
        return new FlightTableHandle(schemaTableName, remoteSchema, remoteTable, constraint,
                Optional.of(newColumns), aggregation, completeSplits, predicates, scanSharing);
    }

    /**
     * Returns a scan of partial aggregation states.
     *
     * @param partialAggregation partial aggregation
     * @return aggregated table handle
     */
    public FlightTableHandle withAggregation(FlightAggregation partialAggregation) {
        return new FlightTableHandle(schemaTableName, remoteSchema, remoteTable, constraint,
                Optional.of(partialAggregation.outputColumns()), Optional.of(partialAggregation), Optional.empty(),
                predicates, scanSharing);
    }

    /**
     * Returns a scan that reads final aggregate rows from the approved Flight plan.
     *
     * @param contracts aggregate expressions used by Flight
     * @param outputs final result columns
     * @param splits endpoints from the same complete-groups plan
     * @return complete aggregation handle
     */
    public FlightTableHandle withCompleteAggregation(FlightAggregation contracts, List<FlightColumnHandle> outputs,
                                                      List<FlightSplit> splits) {
        return new FlightTableHandle(schemaTableName, remoteSchema, remoteTable, constraint,
                Optional.of(outputs), Optional.of(contracts), Optional.of(splits), predicates, scanSharing);
    }

    /**
     * Indicates that the scan already produces aggregate rows.
     *
     * @return whether partial or complete aggregation was applied
     */
    public boolean hasAggregation() {
        return aggregation.isPresent() || completeSplits.isPresent();
    }

    /**
     * Indicates that the scan produces partial aggregation states.
     *
     * @return whether partial aggregation was applied
     */
    public boolean producesPartialAggregation() {
        return aggregation.isPresent() && completeSplits.isEmpty();
    }
}
