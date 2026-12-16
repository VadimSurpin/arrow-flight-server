package pro.surpin.data.arrowflight.trino.metadata;

import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.config.FlightPartitioning;
import pro.surpin.data.arrowflight.trino.pushdown.FlightQueries;
import pro.surpin.data.arrowflight.trino.read.FlightSplit;
import pro.surpin.data.arrowflight.trino.type.ArrowTypes;
import pro.surpin.data.arrowflight.trino.pushdown.FlightFilters;
import pro.surpin.data.arrowflight.trino.pushdown.FlightExpressions;
import pro.surpin.data.arrowflight.trino.pushdown.TypedExpressions;

import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.StandardFunctions;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.TrinoException;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Exposes Flight server schemas and tables to Trino and records scan pushdown. */
public final class FlightMetadata implements ConnectorMetadata {
    private final FlightService service;
    private final String columnQuote;
    private final io.trino.spi.type.TypeManager typeManager;
    private final FlightPartitioning partitioning;
    private final String completeAggregationTable;
    private final Map<String, Map<String, Schema>> tableCache = new ConcurrentHashMap<>();

    /**
     * Creates metadata for one transaction.
     *
     * @param service Flight server access
     */
    public FlightMetadata(FlightService service) {
        this(service, "");
    }

    /**
     * Creates metadata for one transaction.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote used in generated SQL
     */
    public FlightMetadata(FlightService service, String columnQuote) {
        this(service, columnQuote, null);
    }

    /**
     * Creates metadata with native engine logical types.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote
     * @param typeManager engine type manager, or null for SPI scalar types only
     */
    public FlightMetadata(FlightService service, String columnQuote, io.trino.spi.type.TypeManager typeManager) {
        this(service, columnQuote, typeManager, FlightPartitioning.NONE, "");
    }

    /**
     * Creates metadata with optional complete aggregation for a published immutable table.
     *
     * @param service Flight server access
     * @param columnQuote identifier quote used in generated SQL
     * @param typeManager engine type manager, or null for SPI scalar types only
     * @param partitioning read partition settings
     * @param completeAggregationTable qualified remote table name, or empty to disable
     */
    public FlightMetadata(FlightService service, String columnQuote, io.trino.spi.type.TypeManager typeManager,
                          FlightPartitioning partitioning, String completeAggregationTable) {
        this.service = service;
        this.columnQuote = columnQuote;
        this.typeManager = typeManager;
        this.partitioning = partitioning;
        this.completeAggregationTable = completeAggregationTable;
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session) {
        return service.listSchemas().stream().map(FlightMetadata::lower).distinct().toList();
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
        Optional<String> remoteSchema = remoteSchema(tableName.getSchemaName());
        if (remoteSchema.isEmpty()) {
            return null;
        }
        return find(tables(remoteSchema.get()).keySet(), tableName.getTableName())
                .map(remoteTable -> FlightTableHandle.of(tableName, remoteSchema.get(), remoteTable))
                .map(handle -> session != null && Boolean.TRUE.equals(session.getProperty("scan_sharing", Boolean.class))
                        ? handle.withScanSharing() : handle)
                .orElse(null);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        FlightTableHandle handle = (FlightTableHandle) table;
        return new ConnectorTableMetadata(handle.schemaTableName(), columns(handle).stream()
                .map(FlightColumnHandle::toMetadata).toList());
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
        List<String> remoteSchemas = schemaName.map(name -> remoteSchema(name).stream().toList())
                .orElseGet(service::listSchemas);
        List<SchemaTableName> result = new ArrayList<>();
        for (String remoteSchema : remoteSchemas) {
            for (String remoteTable : tables(remoteSchema).keySet()) {
                result.add(new SchemaTableName(lower(remoteSchema), lower(remoteTable)));
            }
        }
        return result;
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        Map<String, ColumnHandle> handles = new LinkedHashMap<>();
        columns((FlightTableHandle) table).forEach(column -> handles.put(column.name(), column));
        return handles;
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle table,
                                           ColumnHandle column) {
        return ((FlightColumnHandle) column).toMetadata();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session,
            ConnectorTableHandle table) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (handle.hasAggregation()) {
            return TableStatistics.empty();
        }
        if (handle.constraint().isNone()) {
            return TableStatistics.builder().setRowCount(Estimate.of(0)).build();
        }
        if (!handle.constraint().isAll() || !handle.predicates().isEmpty()) {
            return TableStatistics.empty();
        }
        List<FlightColumnHandle> requested = handle.columns().orElseGet(() -> columns(handle)).stream()
                .filter(FlightStatistics::supportsColumn)
                .toList();
        List<String> names = requested.stream().map(FlightColumnHandle::remoteName).distinct().toList();
        return service.tableStatistics(handle.remoteSchema(), handle.remoteTable(), names)
                .map(statistics -> FlightStatistics.toTrino(statistics, requested))
                .orElseGet(TableStatistics::empty);
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session,
                                                                       SchemaTablePrefix prefix) {
        Map<SchemaTableName, List<ColumnMetadata>> result = new LinkedHashMap<>();
        for (SchemaTableName name : listTables(session, prefix.getSchema())) {
            if (prefix.getTable().isPresent() && !prefix.getTable().get().equals(name.getTableName())) {
                continue;
            }
            FlightTableHandle handle = (FlightTableHandle) getTableHandle(session, name);
            if (handle != null) {
                result.put(name, columns(handle).stream().map(FlightColumnHandle::toMetadata).toList());
            }
        }
        return result;
    }

    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session, ConnectorTableHandle table, List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (handle.hasAggregation()) {
            return Optional.empty();
        }
        if (Boolean.TRUE.equals(session.getProperty("partial_aggregation_pushdown", Boolean.class))
                && projections.stream().anyMatch(expression -> !(expression instanceof Variable))) {
            Optional<ProjectionApplicationResult<ConnectorTableHandle>> computed =
                    computedProjection(handle, projections, assignments);
            if (computed.isPresent()) {
                return computed;
            }
        }
        Set<String> variables = new LinkedHashSet<>();
        projections.forEach(expression -> collectVariables(expression, variables));
        List<FlightColumnHandle> projected = variables.stream()
                .map(assignments::get).map(FlightColumnHandle.class::cast).distinct().toList();
        if (projected.isEmpty()) {
            List<FlightColumnHandle> all = columns(handle);
            projected = all.isEmpty() ? List.of() : List.of(all.getFirst());
        }
        if (handle.columns().isPresent() && handle.columns().get().equals(projected)) {
            return Optional.empty();
        }
        List<Assignment> resultAssignments = variables.stream()
                .map(name -> new Assignment(name, assignments.get(name),
                        ((FlightColumnHandle) assignments.get(name)).type()))
                .toList();
        return Optional.of(new ProjectionApplicationResult<>(handle.withColumns(projected), projections,
                resultAssignments, false));
    }

    /**
     * Projects expressions whose complete evaluation preserves native semantics.
     *
     * @param handle input table
     * @param projections requested scalar expressions
     * @param assignments source assignments
     * @return computed projection, or empty when any expression requires Trino
     */
    private Optional<ProjectionApplicationResult<ConnectorTableHandle>> computedProjection(
            FlightTableHandle handle, List<ConnectorExpression> projections, Map<String, ColumnHandle> assignments) {
        if (!handle.supportsConditionalExpressionPushdown()) {
            return Optional.empty();
        }
        List<FlightColumnHandle> projected = new ArrayList<>();
        List<ConnectorExpression> outputs = new ArrayList<>();
        List<Assignment> resultAssignments = new ArrayList<>();
        Set<String> names = new LinkedHashSet<>(assignments.keySet());
        columns(handle).forEach(column -> names.add(column.remoteName().toLowerCase(Locale.ROOT)));
        for (ConnectorExpression expression : projections) {
            String name;
            FlightColumnHandle column;
            if (expression instanceof Variable variable) {
                name = variable.getName();
                column = (FlightColumnHandle) assignments.get(name);
            } else {
                Optional<String> sql = TypedExpressions.translate(expression, assignments, columnQuote);
                if (sql.isEmpty()) {
                    return Optional.empty();
                }
                name = "__flight_expr_" + outputs.size();
                while (!names.add(name.toLowerCase(Locale.ROOT))) {
                    name += "_";
                }
                column = new FlightColumnHandle(name, name, expression.getType(), false, sql.get());
            }
            projected.add(column);
            outputs.add(new Variable(name, expression.getType()));
            resultAssignments.add(new Assignment(name, column, expression.getType()));
        }
        return Optional.of(new ProjectionApplicationResult<>(handle.withColumns(projected.stream().distinct().toList()),
                outputs, resultAssignments.stream().distinct().toList(), false));
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(
            ConnectorSession session, ConnectorTableHandle table, long limit) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (handle.hasAggregation() || handle.topN().isPresent()
                || handle.scanLimit().filter(existing -> existing <= limit).isPresent()) {
            return Optional.empty();
        }
        return Optional.of(new LimitApplicationResult<>(handle.withScanLimit(limit), false, false));
    }

    @Override
    public Optional<TopNApplicationResult<ConnectorTableHandle>> applyTopN(
            ConnectorSession session, ConnectorTableHandle table, long topNCount, List<SortItem> sortItems,
            Map<String, ColumnHandle> assignments) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (handle.hasRowLimit() || handle.hasAggregation() || handle.constraint().isNone() || sortItems.isEmpty()
                || Boolean.FALSE.equals(session.getProperty("topn_pushdown", Boolean.class))) {
            return Optional.empty();
        }
        List<FlightTopN.Key> keys = new ArrayList<>();
        for (SortItem item : sortItems) {
            if (!(assignments.get(item.getName()) instanceof FlightColumnHandle column)
                    || column.expression() != null || !supportsTopNComparison(column.type())) {
                return Optional.empty();
            }
            keys.add(new FlightTopN.Key(column.remoteName(), item.getSortOrder()));
        }
        return Optional.of(new TopNApplicationResult<>(handle.withTopN(new FlightTopN(topNCount, keys)), false, false));
    }

    /**
     * Selects exact numeric types that use the same ordering in Trino and DuckDB.
     *
     * @param type type of a physical Arrow-backed column
     * @return whether comparison can be pushed into Flight
     */
    private static boolean supportsTopNComparison(Type type) {
        return type instanceof TinyintType || type instanceof SmallintType || type instanceof IntegerType
                || type instanceof BigintType || type instanceof DecimalType;
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
            ConnectorSession session, ConnectorTableHandle table, Constraint constraint) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (handle.hasAggregation() || handle.hasRowLimit()) {
            return Optional.empty();
        }
        FlightFilters.Pushdown filters = FlightFilters.split(constraint.getSummary());
        TupleDomain<ColumnHandle> merged = handle.constraint().intersect(filters.pushed());
        ConnectorExpression original = constraint.getExpression();
        List<ConnectorExpression> conjuncts = original instanceof Call call
                && call.getFunctionName().equals(StandardFunctions.AND_FUNCTION_NAME)
                ? call.getArguments() : List.of(original);
        Set<String> pushed = new LinkedHashSet<>(handle.predicates());
        List<ConnectorExpression> residuals = new ArrayList<>();
        for (ConnectorExpression conjunct : conjuncts) {
            var sql = conjunct instanceof Constant ? Optional.<String>empty()
                    : FlightExpressions.translate(conjunct, constraint.getAssignments(), columnQuote);
            if (sql.isPresent() && BooleanType.BOOLEAN.equals(conjunct.getType())) {
                pushed.add(sql.orElseThrow());
            } else {
                residuals.add(conjunct);
            }
        }
        List<String> predicates = List.copyOf(pushed);
        if (merged.equals(handle.constraint()) && predicates.equals(handle.predicates())) {
            return Optional.empty();
        }
        ConnectorExpression residual = switch (residuals.size()) {
            case 0 -> new Constant(true, BooleanType.BOOLEAN);
            case 1 -> residuals.getFirst();
            default -> new Call(BooleanType.BOOLEAN, StandardFunctions.AND_FUNCTION_NAME, residuals);
        };
        return Optional.of(new ConstraintApplicationResult<>(handle.withPredicates(merged, predicates),
                filters.remaining(), residual, false));
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session, ConnectorTableHandle table, List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (!completeAggregationTable.equals(handle.remoteSchema() + "." + handle.remoteTable())
                || partitioning.appliesTo(handle.remoteSchema(), handle.remoteTable())
                || handle.hasAggregation() || handle.hasRowLimit() || handle.constraint().isNone()
                || aggregates.isEmpty() || groupingSets.size() != 1 || groupingSets.getFirst().isEmpty()) {
            return Optional.empty();
        }
        List<FlightColumnHandle> groups = new ArrayList<>();
        Set<String> names = new LinkedHashSet<>();
        for (ColumnHandle group : groupingSets.getFirst()) {
            if (!(group instanceof FlightColumnHandle column) || column.expression() != null
                    || !supportsGrouping(column.type()) || !column.remoteName().matches("[A-Za-z_][A-Za-z0-9_]*")
                    || !names.add(lower(column.remoteName()))) {
                return Optional.empty();
            }
            groups.add(column);
        }
        groups.forEach(column -> names.add(lower(column.name())));
        List<AggregateSpec> specifications = new ArrayList<>();
        List<FlightColumnHandle> remoteColumns = new ArrayList<>(groups);
        List<FlightColumnHandle> outputs = new ArrayList<>(groups);
        List<ConnectorExpression> projections = new ArrayList<>();
        List<Assignment> resultAssignments = new ArrayList<>();
        for (int i = 0; i < aggregates.size(); i++) {
            var specification = completeSpecification(aggregates.get(i), assignments, i, names);
            if (specification.isEmpty()) {
                return Optional.empty();
            }
            AggregateSpec spec = specification.orElseThrow();
            specifications.add(spec);
            spec.remoteAggregates().forEach(remote -> remoteColumns.add(remote.output()));
            String name = spec.output().remoteName();
            FlightColumnHandle output = new FlightColumnHandle(name, name, spec.resultType());
            outputs.add(output);
            projections.add(new Variable(name, output.type()));
            resultAssignments.add(new Assignment(name, output, output.type()));
        }

        FlightAggregation aggregation = new FlightAggregation(groups, specifications);
        List<FlightSplit> splits;
        try {
            Optional<String> key = completeGroupKey(handle, groups);
            if (key.isEmpty()) {
                return Optional.empty();
            }
            var plan = service.plan(FlightQueries.complete(handle, aggregation, key.orElseThrow(), columnQuote));
            if (!matchesCompleteSchema(plan.getSchema(), remoteColumns)) {
                return Optional.empty();
            }
            splits = FlightSplit.fromPlan(plan);
        } catch (FlightRuntimeException e) {
            // The server reports unavailable complete-group ranges as a planning error.
            switch (e.status().code()) {
                case INTERNAL, NOT_FOUND, UNIMPLEMENTED -> {
                    return Optional.empty();
                }
                default -> throw e;
            }
        }
        return Optional.of(new AggregationApplicationResult<>(handle.withCompleteAggregation(aggregation, outputs, splits),
                projections, resultAssignments, Map.of(), false));
    }

    /**
     * Selects the grouping column with the most independent file groups.
     *
     * @param table immutable table configured for complete aggregation
     * @param groups physical grouping columns in query order
     * @return the preferred key, or empty when no key qualifies
     */
    private Optional<String> completeGroupKey(FlightTableHandle table, List<FlightColumnHandle> groups) {
        List<String> candidates = groups.stream()
                .filter(column -> column.type() instanceof IntegerType || column.type() instanceof BigintType)
                .map(FlightColumnHandle::remoteName)
                .toList();
        if (groups.size() == 1 || candidates.isEmpty()) {
            return candidates.stream().findFirst();
        }
        return service.tableStatistics(table.remoteSchema(), table.remoteTable(), candidates).flatMap(statistics -> {
            String best = null;
            long bestGroups = 1;
            for (String candidate : candidates) {
                var column = statistics.columns().get(candidate);
                long count = column == null ? 0 : column.separableGroups().orElse(0);
                if (count > bestGroups) {
                    best = candidate;
                    bestGroups = count;
                }
            }
            return Optional.ofNullable(best);
        });
    }

    /**
     * Builds a physical aggregate for complete grouping, preserving its final Trino type.
     *
     * @param aggregate Trino aggregate request
     * @param assignments projected variables and columns
     * @param ordinal aggregate position used in remote aliases
     * @param names reserved names, updated for an accepted aggregate
     * @return aggregate contract, or empty for an unsupported request
     */
    private static Optional<AggregateSpec> completeSpecification(AggregateFunction aggregate,
            Map<String, ColumnHandle> assignments, int ordinal, Set<String> names) {
        if (aggregate.isDistinct() || aggregate.getFilter().isPresent() || !aggregate.getSortItems().isEmpty()
                || aggregate.getArguments().size() > 1) {
            return Optional.empty();
        }
        AggregateSpec.Function function;
        try {
            function = AggregateSpec.Function.valueOf(aggregate.getFunctionName().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ignored) {
            return Optional.empty();
        }
        Optional<FlightColumnHandle> input = Optional.empty();
        if (!aggregate.getArguments().isEmpty()) {
            if (!(aggregate.getArguments().getFirst() instanceof Variable variable)
                    || !(assignments.get(variable.getName()) instanceof FlightColumnHandle column)
                    || column.expression() != null || !variable.getType().equals(column.type())) {
                return Optional.empty();
            }
            input = Optional.of(column);
        } else if (function != AggregateSpec.Function.COUNT) {
            return Optional.empty();
        }
        Optional<Type> stateType = AggregateSpec.intermediateType(function, input);
        if (stateType.isEmpty()) {
            return Optional.empty();
        }
        String name = "__flight_" + function.name().toLowerCase(Locale.ROOT) + "_" + ordinal;
        while (true) {
            AggregateSpec spec = new AggregateSpec(function, input, new FlightColumnHandle(name, name, stateType.orElseThrow()));
            if (!spec.supportedByServer() || !spec.resultType().equals(aggregate.getOutputType())) {
                return Optional.empty();
            }
            List<String> remoteNames = spec.remoteAggregates().stream()
                    .map(remote -> lower(remote.output().remoteName())).toList();
            if (!names.contains(name) && remoteNames.stream().noneMatch(names::contains)) {
                names.add(name);
                names.addAll(remoteNames);
                return Optional.of(spec);
            }
            name += "_";
        }
    }

    /**
     * Checks that a complete Flight plan exposes the expected grouping and aggregate input columns.
     *
     * @param schema Flight result schema
     * @param columns expected result columns
     * @return whether the server matches the scan's column names and types
     */
    private static boolean matchesCompleteSchema(Schema schema, List<FlightColumnHandle> columns) {
        if (schema == null || schema.getFields().size() != columns.size()) {
            return false;
        }
        for (int i = 0; i < columns.size(); i++) {
            var field = schema.getFields().get(i);
            var column = columns.get(i);
            if (!field.getName().equals(column.remoteName())
                    || ArrowTypes.toTrino(field).filter(column.type()::equals).isEmpty()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Applies supported aggregates with Trino-compatible intermediate types.
     *
     * @param session connector session
     * @param table input table
     * @param aggregates requested aggregates
     * @param assignments input variables and columns
     * @param groupingSets requested grouping sets
     * @param intermediateTypes expected state types in aggregate order
     * @return partial scan, or empty when unsupported
     */
    // The additional SPI method is supplied by trino-fork/flight-connector.patch.
    // Omitting @Override keeps the connector buildable against stock Trino 446.
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyPartialAggregation(
            ConnectorSession session, ConnectorTableHandle table, List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets,
            List<Type> intermediateTypes) {
        FlightTableHandle handle = (FlightTableHandle) table;
        if (!Boolean.TRUE.equals(session.getProperty("partial_aggregation_pushdown", Boolean.class))
                || handle.hasAggregation() || handle.hasRowLimit()
                || groupingSets.size() != 1 || aggregates.isEmpty()
                || intermediateTypes.size() != aggregates.size()) {
            return Optional.empty();
        }
        List<FlightColumnHandle> groups = new ArrayList<>();
        for (ColumnHandle group : groupingSets.getFirst()) {
            if (!(group instanceof FlightColumnHandle column) || column.expression() != null || !supportsGrouping(column.type())) {
                return Optional.empty();
            }
            groups.add(column);
        }
        List<AggregateSpec> specifications = new ArrayList<>();
        List<ConnectorExpression> projections = new ArrayList<>();
        List<Assignment> outputs = new ArrayList<>();
        Set<String> names = new LinkedHashSet<>();
        groups.forEach(column -> names.add(column.remoteName().toLowerCase(Locale.ROOT)));
        for (int i = 0; i < groups.size(); i++) {
            FlightColumnHandle group = groups.get(i);
            outputs.add(new Assignment("group_" + i, group, group.type()));
        }
        for (int i = 0; i < aggregates.size(); i++) {
            AggregateFunction aggregate = aggregates.get(i);
            if (aggregate.isDistinct()
                    || !aggregate.getSortItems().isEmpty()
                    || aggregate.getArguments().size() > 1) {
                return Optional.empty();
            }
            Optional<FlightColumnHandle> input = Optional.empty();
            if (!aggregate.getArguments().isEmpty()) {
                input = aggregateInput(aggregate.getArguments().getFirst(), assignments);
                if (input.isEmpty()) {
                    return Optional.empty();
                }
            }
            AggregateSpec.Function function;
            try {
                function = AggregateSpec.Function.valueOf(aggregate.getFunctionName().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException ignored) {
                return Optional.empty();
            }
            Optional<Type> stateType = AggregateSpec.intermediateType(function, input);
            Optional<FlightColumnHandle> filter = Optional.empty();
            if (aggregate.getFilter().isPresent()) {
                if (function == AggregateSpec.Function.MIN || function == AggregateSpec.Function.MAX) {
                    return Optional.empty();
                }
                filter = aggregateInput(aggregate.getFilter().orElseThrow(), assignments)
                        .filter(column -> BooleanType.BOOLEAN.equals(column.type()));
                if (filter.isEmpty()) {
                    return Optional.empty();
                }
            }
            if (stateType.isEmpty() || !stateType.orElseThrow().equals(intermediateTypes.get(i))) {
                return Optional.empty();
            }
            String name = "__flight_" + aggregate.getFunctionName().toLowerCase(Locale.ROOT) + "_" + i;
            AggregateSpec specification;
            List<String> reserved;
            while (true) {
                FlightColumnHandle output = new FlightColumnHandle(name, name, stateType.orElseThrow());
                specification = new AggregateSpec(function, input, output, filter);
                if (!specification.supportedByServer()
                        || !specification.resultType().equals(aggregate.getOutputType())) {
                    return Optional.empty();
                }
                reserved = new ArrayList<>(specification.remoteAggregates().stream()
                        .map(remote -> remote.output().remoteName().toLowerCase(Locale.ROOT)).toList());
                reserved.add(name.toLowerCase(Locale.ROOT));
                if (reserved.stream().noneMatch(names::contains)) {
                    break;
                }
                name += "_";
            }
            names.addAll(reserved);
            specifications.add(specification);
            outputs.add(new Assignment(name, specification.output(), specification.output().type()));
            projections.add(new Variable(name, specification.output().type()));
        }
        FlightAggregation aggregation = new FlightAggregation(groups, specifications);
        return Optional.of(new AggregationApplicationResult<>(handle.withAggregation(aggregation),
                projections, outputs, Map.of(), false));
    }

    /**
     * Resolves a physical input or a supported expression used only by the aggregate.
     *
     * @param argument typed aggregate input or filter
     * @param assignments physical scan assignments
     * @return input contract when the expression can be rendered
     */
    private Optional<FlightColumnHandle> aggregateInput(ConnectorExpression argument, Map<String, ColumnHandle> assignments) {
        if (argument instanceof Variable variable) {
            return assignments.get(variable.getName()) instanceof FlightColumnHandle column
                    && column.expression() == null && column.type().equals(variable.getType())
                    ? Optional.of(column) : Optional.empty();
        }
        if (io.trino.spi.type.DoubleType.DOUBLE.equals(argument.getType())) {
            Set<String> variables = new LinkedHashSet<>();
            collectVariables(argument, variables);
            if (variables.stream().map(assignments::get).noneMatch(column -> column instanceof FlightColumnHandle physical
                    && (io.trino.spi.type.DoubleType.DOUBLE.equals(physical.type())
                    || io.trino.spi.type.RealType.REAL.equals(physical.type())))) {
                return Optional.empty();
            }
        }
        return FlightExpressions.translate(argument, assignments, columnQuote)
                .map(sql -> new FlightColumnHandle("expression", "expression", argument.getType(), false, sql));
    }

    /**
     * Checks types supported by the initial count contract.
     *
     * @param type input type
     * @return whether the type has supported equality and null semantics
     */
    private static boolean supportsGrouping(Type type) {
        return type instanceof BigintType || type instanceof IntegerType || type instanceof SmallintType
                || type instanceof TinyintType || type instanceof BooleanType || type instanceof VarcharType;
    }

    /**
     * Collects input variables used by a projection expression.
     *
     * @param expression projection expression
     * @param variables referenced variable names
     */
    private static void collectVariables(ConnectorExpression expression, Set<String> variables) {
        if (expression instanceof Variable variable) {
            variables.add(variable.getName());
        } else {
            expression.getChildren().forEach(child -> collectVariables(child, variables));
        }
    }

    /**
     * Checks required composite members against the scalar ordering contracts.
     *
     * @param field source composite field
     * @return whether every compared member is non-null and has compatible ordering
     */
    private static boolean compositeOrder(Field field) {
        var type = field.getType();
        if (!(type instanceof org.apache.arrow.vector.types.pojo.ArrowType.List
                || type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Struct)
                || field.getChildren().isEmpty()) {
            return false;
        }
        for (Field child : field.getChildren()) {
            if (child.isNullable()) {
                return false;
            }
            if (!child.getChildren().isEmpty()) {
                if (!compositeOrder(child)) {
                    return false;
                }
            } else {
                Optional<Type> member = ArrowTypes.toTrino(child);
                if (member.isEmpty() || member.get() instanceof io.trino.spi.type.RealType
                        || member.get() instanceof io.trino.spi.type.DoubleType
                        || member.get() instanceof io.trino.spi.type.CharType
                        || AggregateSpec.intermediateType(AggregateSpec.Function.MIN, Optional.of(
                                new FlightColumnHandle(child.getName(), child.getName(), member.get()))).isEmpty()) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Lists the readable columns of a table.
     *
     * @param handle table handle
     * @return column handles in table order
     * @throws IllegalStateException if the table no longer exists
     */
    List<FlightColumnHandle> columns(FlightTableHandle handle) {
        if (handle.completeSplits().isPresent()) {
            return handle.columns().orElseThrow();
        }
        if (handle.aggregation().isPresent()) {
            return handle.aggregation().orElseThrow().outputColumns();
        }
        Schema schema = tables(handle.remoteSchema()).get(handle.remoteTable());
        if (schema == null) {
            throw new IllegalStateException("Flight table disappeared: " + handle.schemaTableName());
        }
        Map<String, FlightColumnHandle> columns = new LinkedHashMap<>();
        for (Field field : schema.getFields()) {
            Type type = ArrowTypes.toTrino(field, typeManager).orElseThrow(() -> new TrinoException(NOT_SUPPORTED,
                    "Unsupported Arrow type for Flight column " + field.getName() + ": " + field.getType()));
            String name = lower(field.getName());
            if (columns.containsKey(name)) {
                throw new TrinoException(NOT_SUPPORTED, "Ambiguous Flight column name ignoring case: " + name);
            }
            columns.put(name, new FlightColumnHandle(name, field.getName(), type, compositeOrder(field)));
        }
        return List.copyOf(columns.values());
    }

    /**
     * Resolves a Trino schema name to the server name.
     *
     * @param schema Trino schema name
     * @return remote schema name, or empty when absent
     */
    private Optional<String> remoteSchema(String schema) {
        return find(service.listSchemas(), schema);
    }

    /**
     * Lists the tables of a schema once per transaction.
     *
     * @param remoteSchema remote schema name
     * @return remote table name to Arrow schema
     */
    private Map<String, Schema> tables(String remoteSchema) {
        return tableCache.computeIfAbsent(remoteSchema, service::listTables);
    }

    /**
     * Finds a remote name by exact match, then by case-insensitive match.
     *
     * @param remoteNames remote names
     * @param name Trino name
     * @return remote name, or empty when absent
     */
    private static Optional<String> find(Iterable<String> remoteNames, String name) {
        Optional<String> ignoringCase = Optional.empty();
        for (String remote : remoteNames) {
            if (remote.equals(name)) {
                return Optional.of(remote);
            }
            if (ignoringCase.isEmpty() && remote.equalsIgnoreCase(name)) {
                ignoringCase = Optional.of(remote);
            }
        }
        return ignoringCase;
    }

    /**
     * Lower-cases a name the way Trino does.
     *
     * @param name name
     * @return lower-case name
     */
    private static String lower(String name) {
        return name.toLowerCase(Locale.ENGLISH);
    }
}
