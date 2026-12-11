package pro.surpin.data.arrowflight.trino.metadata;

import pro.surpin.data.arrowflight.trino.FlightConnector;
import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.client.FlightTableStatistics;
import pro.surpin.data.arrowflight.trino.read.FlightPageSourceProvider;
import pro.surpin.data.arrowflight.trino.read.FlightSplitManager;

import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.VarcharType;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pro.surpin.data.arrowflight.client.query.QueryEndpoints;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.nio.charset.StandardCharsets;
import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("unit")
class FlightMetadataTest {
    private static final ConnectorSession SESSION = mock(ConnectorSession.class);
    private static final Schema ORDERS = new Schema(List.of(
            new Field("ID", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("Name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)));

    private FlightService service;
    private FlightMetadata metadata;

    /** Checks that Trino keeps its global limit and that a later filter stays above the limited scan. */
    @Test
    void appliesOnlyAStrongerLocalLimit() {
        var result = metadata.applyLimit(SESSION, orders(), 10).orElseThrow();
        var limited = (FlightTableHandle) result.getHandle();
        var id = new FlightColumnHandle("id", "ID", BigintType.BIGINT);
        var filter = new Constraint(TupleDomain.withColumnDomains(Map.of(id, Domain.notNull(id.type()))));

        assertEquals(Optional.of(10L), limited.scanLimit());
        assertTrue(!result.isLimitGuaranteed());
        assertTrue(metadata.applyLimit(SESSION, limited, 10).isEmpty());
        assertTrue(metadata.applyLimit(SESSION, limited, 20).isEmpty());
        assertEquals(Optional.of(3L), ((FlightTableHandle) metadata.applyLimit(SESSION, limited, 3)
                .orElseThrow().getHandle()).scanLimit());
        assertTrue(metadata.applyFilter(SESSION, limited, filter).isEmpty());
        assertTrue(!limited.withScanSharing().supportsScanSharing());
    }

    /** Checks conjunctions keep unsupported predicates and repeated application leaves the scan stable. */
    @Test
    void pushesSafeConjunctsAndKeepsResiduals() {
        var booleanType = io.trino.spi.type.BooleanType.BOOLEAN;
        var id = new FlightColumnHandle("id", "ID", BigintType.BIGINT);
        var other = new FlightColumnHandle("other", "Other", BigintType.BIGINT);
        var columns = Map.<String, ColumnHandle>of("id", id, "other", other);
        var left = new Variable("id", id.type());
        var right = new Variable("other", other.type());
        var comparison = new io.trino.spi.expression.Call(booleanType,
                io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME, List.of(left, right));
        var unsupported = new io.trino.spi.expression.Call(booleanType,
                new io.trino.spi.expression.FunctionName("unsupported"), List.of(left));
        var expression = new io.trino.spi.expression.Call(booleanType,
                io.trino.spi.expression.StandardFunctions.AND_FUNCTION_NAME, List.of(comparison, unsupported));
        var handle = FlightTableHandle.of(new SchemaTableName("s", "orders"), "s", "orders");
        var constraint = new Constraint(TupleDomain.all(), expression, columns);
        var result = metadata.applyFilter(SESSION, handle, constraint).orElseThrow();
        var pushed = (FlightTableHandle) result.getHandle();
        assertEquals(List.of("(\"ID\" < \"Other\")"), pushed.predicates());
        assertEquals(Optional.of(unsupported), result.getRemainingExpression());
        assertTrue(metadata.applyFilter(SESSION, pushed, constraint).isEmpty());

        var disjunction = new io.trino.spi.expression.Call(booleanType,
                io.trino.spi.expression.StandardFunctions.OR_FUNCTION_NAME, List.of(comparison, unsupported));
        assertTrue(metadata.applyFilter(SESSION, handle, new Constraint(TupleDomain.all(), disjunction, columns)).isEmpty());
    }

    /** Checks LIKE literals are escaped for SQL while retaining their wildcard characters. */
    @Test
    void pushesLikeWithSqlQuoting() {
        var type = VarcharType.VARCHAR;
        var column = new FlightColumnHandle("name", "Name", type);
        var pattern = new io.trino.spi.expression.Constant(io.airlift.slice.Slices.utf8Slice("a'%_"), type);
        var like = new io.trino.spi.expression.Call(io.trino.spi.type.BooleanType.BOOLEAN,
                io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME, List.of(new Variable("name", type), pattern));
        var table = FlightTableHandle.of(new SchemaTableName("s", "orders"), "s", "orders");
        var result = metadata.applyFilter(SESSION, table,
                new Constraint(TupleDomain.all(), like, Map.of("name", column))).orElseThrow();
        assertEquals(List.of("(\"Name\" LIKE 'a''%_')"), ((FlightTableHandle) result.getHandle()).predicates());
    }

    /** Checks computed projections and their domain filters stay in Trino on main. */
    @Test
    void retainsComputedProjectionWithoutPushingAliasFilter() {
        var session = mock(ConnectorSession.class);
        when(session.getProperty("partial_aggregation_pushdown", Boolean.class)).thenReturn(true);
        var id = new FlightColumnHandle("id", "ID", BigintType.BIGINT);
        var decimal = io.trino.spi.type.DecimalType.createDecimalType(19, 0);
        var expression = new io.trino.spi.expression.Call(decimal,
                io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME,
                List.of(new Variable("id", id.type())));
        var result = metadata.applyProjection(session, orders(), List.of(expression), Map.of("id", id)).orElseThrow();
        var handle = (FlightTableHandle) result.getHandle();
        var column = handle.columns().orElseThrow().getFirst();
        assertNull(column.expression());
        assertEquals(List.of(expression), result.getProjections());
        column = new FlightColumnHandle("alias", "alias", decimal, false, "CAST(ID AS DECIMAL(19,0))");
        var split = pro.surpin.data.arrowflight.trino.pushdown.FlightFilters.split(
                TupleDomain.withColumnDomains(Map.of(column, Domain.notNull(decimal))));
        assertTrue(split.pushed().isAll());
        assertTrue(!split.remaining().isAll());
    }

    @BeforeEach
    void setUp() {
        service = mock(FlightService.class);
        when(service.listSchemas()).thenReturn(List.of("Sales", "hr"));
        Map<String, Schema> sales = new LinkedHashMap<>();
        sales.put("Orders", ORDERS);
        when(service.listTables("Sales")).thenReturn(sales);
        when(service.listTables("hr")).thenReturn(Map.of("people", new Schema(List.of())));
        metadata = new FlightMetadata(service);
    }

    private FlightTableHandle orders() {
        return (FlightTableHandle) metadata.getTableHandle(SESSION, new SchemaTableName("sales", "orders"));
    }

    /** Checks composite comparison guarantees depend on required nonfloating members. */
    @Test
    void preservesCompositeComparisonGuarantees() {
        var required = new Field("element", FieldType.notNullable(new ArrowType.Int(64, true)), null);
        var nullable = new Field("element", FieldType.nullable(new ArrowType.Int(64, true)), null);
        var floating = new Field("element", FieldType.notNullable(
                new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
        var character = new Field("element", new FieldType(false, ArrowType.Utf8.INSTANCE, null,
                Map.of("arrowflight:logical_type", "char(2)")), null);
        var fields = List.of(new Field("safe", FieldType.nullable(ArrowType.List.INSTANCE), List.of(required)),
                new Field("nullable", FieldType.nullable(ArrowType.List.INSTANCE), List.of(nullable)),
                new Field("floating", FieldType.nullable(ArrowType.List.INSTANCE), List.of(floating)),
                new Field("character", FieldType.nullable(ArrowType.List.INSTANCE), List.of(character)));
        when(service.listTables("Sales")).thenReturn(Map.of("Orders", new Schema(fields)));
        var handles = metadata.getColumnHandles(SESSION, orders());
        assertTrue(((FlightColumnHandle) handles.get("safe")).nullFreeOrder());
        assertTrue(!((FlightColumnHandle) handles.get("nullable")).nullFreeOrder());
        assertTrue(!((FlightColumnHandle) handles.get("floating")).nullFreeOrder());
        assertTrue(!((FlightColumnHandle) handles.get("character")).nullFreeOrder());
    }

    @Test
    void listsLowerCaseSchemasAndTables() {
        assertEquals(List.of("sales", "hr"), metadata.listSchemaNames(SESSION));
        assertEquals(List.of(new SchemaTableName("sales", "orders"), new SchemaTableName("hr", "people")),
                metadata.listTables(SESSION, Optional.empty()));
        assertEquals(List.of(new SchemaTableName("sales", "orders")),
                metadata.listTables(SESSION, Optional.of("sales")));
        assertEquals(List.of(), metadata.listTables(SESSION, Optional.of("missing")));
    }

    @Test
    void resolvesRemoteNamesIgnoringCase() {
        FlightTableHandle handle = orders();
        assertEquals("Sales", handle.remoteSchema());
        assertEquals("Orders", handle.remoteTable());
        assertTrue(handle.constraint().isAll());
        assertNull(metadata.getTableHandle(SESSION, new SchemaTableName("sales", "missing")));
        assertNull(metadata.getTableHandle(SESSION, new SchemaTableName("missing", "orders")));
    }

    @Test
    void cachesTableListingPerTransaction() {
        orders();
        orders();
        verify(service, times(1)).listTables("Sales");
    }

    @Test
    void preservesSupportedColumns() {
        FlightTableHandle handle = orders();
        List<ColumnMetadata> columns = metadata.getTableMetadata(SESSION, handle).getColumns();
        assertEquals(List.of(new ColumnMetadata("id", BigintType.BIGINT), new ColumnMetadata("name", VarcharType.VARCHAR)),
                columns);
        Map<String, ColumnHandle> handles = metadata.getColumnHandles(SESSION, handle);
        assertEquals(new FlightColumnHandle("id", "ID", BigintType.BIGINT), handles.get("id"));
        assertEquals(new ColumnMetadata("name", VarcharType.VARCHAR),
                metadata.getColumnMetadata(SESSION, handle, handles.get("name")));
    }

    /** Checks unsupported fields fail explicitly instead of disappearing from SELECT star. */
    @Test
    void rejectsUnsupportedColumns() {
        when(service.listTables("Sales")).thenReturn(Map.of("Orders", new Schema(List.of(
                new Field("half", FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.HALF)), null)))));
        var failure = assertThrows(io.trino.spi.TrinoException.class,
                () -> metadata.getColumnHandles(SESSION, orders()));
        assertTrue(failure.getMessage().contains("half"));
        assertTrue(failure.getMessage().contains("Unsupported Arrow type"));
    }

    /** Checks case-insensitive column collisions produce an explicit error. */
    @Test
    void rejectsAmbiguousColumns() {
        when(service.listTables("Sales")).thenReturn(Map.of("Orders", new Schema(List.of(
                new Field("ID", FieldType.nullable(new ArrowType.Int(64, true)), null),
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null)))));
        var failure = assertThrows(io.trino.spi.TrinoException.class,
                () -> metadata.getColumnHandles(SESSION, orders()));
        assertTrue(failure.getMessage().contains("Ambiguous"));
    }

    @Test
    void listsTableColumnsByPrefix() {
        Map<SchemaTableName, List<ColumnMetadata>> all = metadata.listTableColumns(SESSION, new SchemaTablePrefix());
        assertEquals(2, all.size());
        Map<SchemaTableName, List<ColumnMetadata>> one = metadata.listTableColumns(SESSION,
                new SchemaTablePrefix("sales", "orders"));
        assertEquals(List.of(new SchemaTableName("sales", "orders")), List.copyOf(one.keySet()));
        assertEquals(Map.of(), metadata.listTableColumns(SESSION, new SchemaTablePrefix("sales", "nothing")));
    }

    @Test
    void failsWhenTableDisappears() {
        FlightTableHandle handle = FlightTableHandle.of(new SchemaTableName("sales", "gone"), "Sales", "Gone");
        assertThrows(IllegalStateException.class, () -> metadata.getTableMetadata(SESSION, handle));
    }

    @Test
    void appliesProjection() {
        FlightTableHandle handle = orders();
        FlightColumnHandle name = (FlightColumnHandle) metadata.getColumnHandles(SESSION, handle).get("name");
        List<ConnectorExpression> projections = List.of(new Variable("n", VarcharType.VARCHAR));
        Optional<ProjectionApplicationResult<ConnectorTableHandle>> result =
                metadata.applyProjection(SESSION, handle, projections, Map.of("n", name));

        FlightTableHandle projected = (FlightTableHandle) result.orElseThrow().getHandle();
        assertEquals(Optional.of(List.of(name)), projected.columns());
        Assignment assignment = result.get().getAssignments().getFirst();
        assertEquals("n", assignment.getVariable());
        assertEquals(VarcharType.VARCHAR, assignment.getType());
        assertEquals(projections, result.get().getProjections());

        assertTrue(metadata.applyProjection(SESSION, projected, projections, Map.of("n", name)).isEmpty());
    }

    @Test
    void readsOneColumnWhenNoColumnIsProjected() {
        FlightTableHandle projected = (FlightTableHandle) metadata.applyProjection(SESSION, orders(), List.of(), Map.of())
                .orElseThrow().getHandle();
        assertEquals(Optional.of(List.of(new FlightColumnHandle("id", "ID", BigintType.BIGINT))),
                projected.columns());

        FlightTableHandle empty = (FlightTableHandle) metadata.getTableHandle(SESSION, new SchemaTableName("hr", "people"));
        FlightTableHandle emptyProjected = (FlightTableHandle) metadata.applyProjection(SESSION, empty, List.of(), Map.of())
                .orElseThrow().getHandle();
        assertEquals(Optional.of(List.of()), emptyProjected.columns());
    }

    @Test
    void appliesExactFilterWithoutRemainingDomain() {
        FlightTableHandle handle = orders();
        ColumnHandle id = metadata.getColumnHandles(SESSION, handle).get("id");
        TupleDomain<ColumnHandle> summary = TupleDomain.withColumnDomains(
                Map.of(id, Domain.singleValue(BigintType.BIGINT, 3L)));

        ConstraintApplicationResult<ConnectorTableHandle> result =
                metadata.applyFilter(SESSION, handle, new Constraint(summary)).orElseThrow();

        assertEquals(summary, ((FlightTableHandle) result.getHandle()).constraint());
        assertTrue(result.getRemainingFilter().isAll());
        assertTrue(metadata.applyFilter(SESSION, result.getHandle(), new Constraint(summary)).isEmpty());
    }

    /**
     * Maps server estimates to the corresponding Trino column handles.
     *
     * @throws IOException if the response fixture is invalid
     */
    @Test
    void reportsServerStatisticsToTrino() throws IOException {
        var source = FlightTableStatistics.parse("""
                {"rows":125,"columns":{
                    "ID":{"min":1,"max":100,"nulls":25,"bytes":800,"ndv":80,"separableGroups":2},
                    "Name":{"min":1,"max":20,"nulls":0,"bytes":340,"ndv":null}
                }}
                """.getBytes(StandardCharsets.UTF_8));
        when(service.tableStatistics("Sales", "Orders", List.of("ID", "Name"))).thenReturn(Optional.of(source));

        io.trino.spi.statistics.TableStatistics statistics =
                metadata.getTableStatistics(SESSION, orders());

        assertEquals(125.0, statistics.getRowCount().getValue());
        var handles = metadata.getColumnHandles(SESSION, orders());
        var id = statistics.getColumnStatistics().get(handles.get("id"));
        assertEquals(80.0, id.getDistinctValuesCount().getValue());
        assertEquals(0.2, id.getNullsFraction().getValue());
        assertEquals(800.0, id.getDataSize().getValue());
        assertEquals(new io.trino.spi.statistics.DoubleRange(1, 100), id.getRange().orElseThrow());
        var name = statistics.getColumnStatistics().get(handles.get("name"));
        assertTrue(name.getDistinctValuesCount().isUnknown());
        assertTrue(name.getRange().isEmpty());
        assertEquals(0.0, name.getNullsFraction().getValue());
    }

    /**
     * Requests physical projection names and omits unsafe bounds or null fractions.
     *
     * @throws IOException if the response fixture is invalid
     */
    @Test
    void keepsProjectedUnknownEstimatesUnknown() throws IOException {
        var source = FlightTableStatistics.parse("""
                {"rows":0,"columns":{"ID":{
                    "min":9007199254740992.0,"max":9007199254740994.0,"nulls":0,"bytes":0
                }}}
                """.getBytes(StandardCharsets.UTF_8));
        when(service.tableStatistics("Sales", "Orders", List.of("ID"))).thenReturn(Optional.of(source));
        var table = orders();
        var id = (FlightColumnHandle) metadata.getColumnHandles(SESSION, table).get("id");
        var statistics = metadata.getTableStatistics(SESSION, table.withColumns(List.of(id)));
        assertEquals(0.0, statistics.getRowCount().getValue());
        assertEquals(1, statistics.getColumnStatistics().size());
        var column = statistics.getColumnStatistics().get(id);
        assertTrue(column.getNullsFraction().isUnknown());
        assertTrue(column.getRange().isEmpty());
        assertEquals(0.0, column.getDataSize().getValue());
        verify(service).tableStatistics("Sales", "Orders", List.of("ID"));
    }

    /** Keeps unavailable table statistics unknown. */
    @Test
    void keepsUnavailableRowCountUnknown() {
        when(service.tableStatistics("Sales", "Orders", List.of("ID", "Name"))).thenReturn(Optional.empty());

        assertTrue(metadata.getTableStatistics(SESSION, orders()).isEmpty());
    }

    /** Checks table statistics are not presented as filtered query statistics. */
    @Test
    void keepsFilteredEstimatesUnknownAndEmptyInputAtZero() {
        FlightTableHandle table = orders();
        ColumnHandle id = metadata.getColumnHandles(SESSION, table).get("id");
        var filter = TupleDomain.<ColumnHandle>withColumnDomains(Map.of(id, Domain.singleValue(BigintType.BIGINT, 3L)));
        assertTrue(metadata.getTableStatistics(SESSION, table.withConstraint(filter)).isEmpty());
        assertEquals(0.0, metadata.getTableStatistics(SESSION, table.withConstraint(TupleDomain.none()))
                .getRowCount().getValue());
        org.mockito.Mockito.verify(service, org.mockito.Mockito.never()).tableStatistics(
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyList());
    }

    @Test
    void connectorWiresComponents() {
        FlightConnector connector = new FlightConnector(service, "");
        assertEquals(FlightTransactionHandle.INSTANCE, connector.beginTransaction(null, true, true));
        assertTrue(connector.getMetadata(SESSION, FlightTransactionHandle.INSTANCE) instanceof FlightMetadata);
        assertTrue(connector.getSplitManager() instanceof FlightSplitManager);
        assertTrue(connector.getPageSourceProvider() instanceof FlightPageSourceProvider);
        when(service.plan(org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(new QueryEndpoints(ORDERS, new pro.surpin.data.arrowflight.client.query.Endpoint[0]));
        connector.shutdown();
        verify(service).close();
    }
}
