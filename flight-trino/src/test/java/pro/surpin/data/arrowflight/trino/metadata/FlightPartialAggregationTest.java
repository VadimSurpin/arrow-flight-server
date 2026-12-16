package pro.surpin.data.arrowflight.trino.metadata;

import pro.surpin.data.arrowflight.client.query.Endpoint;
import pro.surpin.data.arrowflight.client.query.QueryEndpoints;
import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.client.FlightTableStatistics;
import pro.surpin.data.arrowflight.trino.config.FlightPartitioning;
import pro.surpin.data.arrowflight.trino.read.FlightSplit;
import pro.surpin.data.arrowflight.trino.read.FlightSplitManager;
import pro.surpin.data.arrowflight.trino.pushdown.FlightQueries;

import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.verifyNoInteractions;

/** Checks partial count contracts and aggregate scan SQL. */
@Tag("unit")
class FlightPartialAggregationTest {
    private static final FlightColumnHandle KEY = new FlightColumnHandle("key", "Key", BIGINT);
    private static final FlightColumnHandle VALUE = new FlightColumnHandle("value", "Value", VARCHAR);
    private static final FlightTableHandle TABLE = FlightTableHandle.of(new SchemaTableName("s", "t"), "S", "T");
    private static final Map<String, ColumnHandle> INPUTS = Map.of("k", KEY, "v", VALUE);

    /** Checks aggregate masks do not become scan predicates that remove whole groups. */
    @Test
    void retainsFilteredCountWithoutFilteringGroups() {
        var mask = new FlightColumnHandle("mask", "Mask", io.trino.spi.type.BooleanType.BOOLEAN);
        var aggregate = new AggregateFunction("count", BIGINT, List.of(), List.of(), false,
                Optional.of(new Variable("mask", mask.type())));
        var metadata = new FlightMetadata(mock(FlightService.class));
        var result = metadata.applyPartialAggregation(session(true), TABLE, List.of(aggregate),
                Map.of("k", KEY, "mask", mask), List.of(List.of(KEY)), List.of(BIGINT)).orElseThrow();
        assertEquals("SELECT Key, COUNT(CASE WHEN Mask THEN 1 END) AS __flight_count_0 FROM S.T GROUP BY Key",
                FlightQueries.select((FlightTableHandle) result.getHandle(), ""));
        var invalid = new AggregateFunction("count", BIGINT, List.of(), List.of(), false,
                Optional.of(new Variable("k", BIGINT)));
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(invalid), INPUTS,
                List.of(List.of()), List.of(BIGINT)).isEmpty());
    }

    /**
     * Creates a session with the partial pushdown setting.
     *
     * @param enabled partial pushdown setting
     * @return session
     */
    private static ConnectorSession session(boolean enabled) {
        ConnectorSession session = mock(ConnectorSession.class);
        when(session.getProperty("partial_aggregation_pushdown", Boolean.class)).thenReturn(enabled);
        return session;
    }

    /**
     * Creates a count aggregate.
     *
     * @param arguments count arguments
     * @return aggregate
     */
    private static AggregateFunction count(List<ConnectorExpression> arguments) {
        return new AggregateFunction("count", BIGINT, arguments, List.of(), false, Optional.empty());
    }

    /** Checks multiple count states, filters, grouping and quoted SQL. */
    @Test
    void buildsCountStatesAndGroupedSql() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        var filter = TupleDomain.<ColumnHandle>withColumnDomains(Map.of(KEY, Domain.singleValue(BIGINT, 7L)));
        var result = metadata.applyPartialAggregation(session(true), TABLE.withConstraint(filter),
                List.of(count(List.of()), count(List.of(new Variable("v", VARCHAR)))), INPUTS,
                List.of(List.of(KEY)), List.of(BIGINT, BIGINT)).orElseThrow();
        FlightTableHandle table = (FlightTableHandle) result.getHandle();
        assertEquals(3, table.columns().orElseThrow().size());
        assertEquals(List.of(new Variable("__flight_count_0", BIGINT), new Variable("__flight_count_1", BIGINT)),
                result.getProjections());
        assertEquals("SELECT \"Key\", COUNT(*) AS \"__flight_count_0\", COUNT(\"Value\") AS \"__flight_count_1\""
                        + " FROM \"S\".\"T\" WHERE \"Key\" = 7 GROUP BY \"Key\"",
                FlightQueries.select(table, "\""));
        assertEquals("SELECT Key, COUNT(*) AS __flight_count_0, COUNT(Value) AS __flight_count_1"
                        + " FROM S.T WHERE (Key = 7) AND (Key < 10) GROUP BY Key",
                FlightQueries.select(table, "", "Key < 10"));
        assertEquals(List.of(KEY, table.aggregation().orElseThrow().aggregates().getFirst().output(),
                table.aggregation().orElseThrow().aggregates().getLast().output()),
                metadata.getColumnHandles(session(true), table).values().stream().toList());
        assertTrue(metadata.getTableStatistics(session(true), table).isEmpty());
        assertTrue(metadata.applyFilter(session(true), table, new Constraint(filter)).isEmpty());
        assertTrue(metadata.applyProjection(session(true), table, List.of(), Map.of()).isEmpty());
        assertTrue(metadata.applyPartialAggregation(session(true), table, List.of(count(List.of())),
                INPUTS, List.of(List.of(KEY)), List.of(BIGINT)).isEmpty());
    }

    /**
     * Checks the final scan keeps the exact server plan and exposes the count as a scalar.
     *
     * @throws Exception if split retrieval fails
     */
    @Test
    void readsFinalCountFromApprovedEndpoints() throws Exception {
        FlightService service = mock(FlightService.class);
        FlightMetadata metadata = new FlightMetadata(service, "", null, FlightPartitioning.NONE, "S.T");
        String sql = "/*+ complete_groups(Key) */ SELECT Key, COUNT(*) AS __flight_count_0 FROM S.T GROUP BY Key";
        FieldType bigint = FieldType.nullable(new ArrowType.Int(64, true));
        Schema schema = new Schema(List.of(new Field("Key", bigint, null), new Field("__flight_count_0", bigint, null)));
        when(service.plan(sql)).thenReturn(new QueryEndpoints(schema, new Endpoint[] {
                new Endpoint(new URI[] {URI.create("grpc+tcp://node1:32010")}, new byte[] {1}),
                new Endpoint(new URI[0], new byte[] {2})}));
        var result = metadata.applyAggregation(session(false), TABLE, List.of(count(List.of())),
                INPUTS, List.of(List.of(KEY))).orElseThrow();
        FlightTableHandle handle = (FlightTableHandle) result.getHandle();
        assertFalse(handle.producesPartialAggregation());
        assertEquals(List.of(new Variable("__flight_count_0", BIGINT)), result.getProjections());
        assertTrue(metadata.applyFilter(session(false), handle, Constraint.alwaysTrue()).isEmpty());
        try (var source = new FlightSplitManager(service, "").getSplits(FlightTransactionHandle.INSTANCE,
                session(false), handle, DynamicFilter.EMPTY, Constraint.alwaysTrue())) {
            assertEquals(List.of(new FlightSplit(List.of("grpc+tcp://node1:32010"), new byte[] {1}),
                    new FlightSplit(List.of(), new byte[] {2})), source.getNextBatch(100).get().getSplits());
        }
        verify(service).plan(sql);
        verifyNoMoreInteractions(service);
    }

    /**
     * Checks key selection, grouping order and reuse of the approved multi-column tickets.
     *
     * @throws Exception if statistics or split retrieval fails
     */
    @Test
    void selectsMostSeparableKeyWithoutReorderingGroups() throws Exception {
        FlightService service = mock(FlightService.class);
        var metadata = new FlightMetadata(service, "", null, FlightPartitioning.NONE, "S.T");
        var other = new FlightColumnHandle("other", "Other", io.trino.spi.type.IntegerType.INTEGER);
        var candidates = List.of("Key", "Other");
        String json = """
                {"columns":{"Key":{"separableGroups":2},"Other":{"separableGroups":4}}}
                """;
        when(service.tableStatistics("S", "T", candidates))
                .thenReturn(Optional.of(FlightTableStatistics.parse(json.getBytes(StandardCharsets.UTF_8))));
        String sql = "/*+ complete_groups(Other) */ SELECT Key, Value, Other, COUNT(*) AS __flight_count_0"
                + " FROM S.T GROUP BY Key, Value, Other";
        FieldType bigint = FieldType.nullable(new ArrowType.Int(64, true));
        Schema schema = new Schema(List.of(new Field("Key", bigint, null),
                Field.nullable("Value", new ArrowType.Utf8()), Field.nullable("Other", new ArrowType.Int(32, true)),
                new Field("__flight_count_0", bigint, null)));
        when(service.plan(sql)).thenReturn(new QueryEndpoints(schema, new Endpoint[] {
                new Endpoint(new URI[0], new byte[] {3}), new Endpoint(new URI[0], new byte[] {4})}));
        var result = metadata.applyAggregation(session(false), TABLE, List.of(count(List.of())),
                INPUTS, List.of(List.of(KEY, VALUE, other))).orElseThrow();
        var handle = (FlightTableHandle) result.getHandle();
        assertEquals(List.of(KEY, VALUE, other), handle.aggregation().orElseThrow().groupingColumns());
        try (var source = new FlightSplitManager(service, "").getSplits(FlightTransactionHandle.INSTANCE,
                session(false), handle, DynamicFilter.EMPTY, Constraint.alwaysTrue())) {
            assertEquals(List.of(new FlightSplit(List.of(), new byte[] {3}), new FlightSplit(List.of(), new byte[] {4})),
                    source.getNextBatch(100).get().getSplits());
        }
        verify(service).tableStatistics("S", "T", candidates);
        verify(service).plan(sql);
        verifyNoMoreInteractions(service);
    }

    /**
     * Checks ties, missing ranges, incompatible plans and unsupported grouping columns.
     *
     * @throws Exception if statistics cannot be parsed
     */
    @Test
    void declinesUnconfirmedMultiColumnGroups() throws Exception {
        FlightService service = mock(FlightService.class);
        var metadata = new FlightMetadata(service, "", null, FlightPartitioning.NONE, "S.T");
        var other = new FlightColumnHandle("other", "Other", BIGINT);
        var groups = List.of(List.<ColumnHandle>of(KEY, other));
        var aggregate = List.of(count(List.of()));
        var computed = new FlightColumnHandle("x", "X", BIGINT, false, "Key + 1");
        for (var invalid : List.of(List.of(VALUE), List.of(KEY, KEY), List.of(KEY, computed),
                List.of(KEY, new FlightColumnHandle("x", "bad name", BIGINT)),
                List.of(KEY, new FlightColumnHandle("x", "X", DOUBLE)))) {
            assertTrue(metadata.applyAggregation(session(false), TABLE, aggregate, INPUTS,
                    List.of(List.copyOf(invalid))).isEmpty());
        }
        verifyNoInteractions(service);
        String missing = """
                {"columns":{"Key":{"separableGroups":1}}}
                """;
        String tie = """
                {"columns":{"Key":{"separableGroups":2},"Other":{"separableGroups":2}}}
                """;
        when(service.tableStatistics("S", "T", List.of("Key", "Other"))).thenReturn(Optional.empty())
                .thenReturn(Optional.of(FlightTableStatistics.parse(missing.getBytes(StandardCharsets.UTF_8))))
                .thenReturn(Optional.of(FlightTableStatistics.parse(tie.getBytes(StandardCharsets.UTF_8))));
        String sql = "/*+ complete_groups(Key) */ SELECT Key, Other, COUNT(*) AS __flight_count_0 FROM S.T GROUP BY Key, Other";
        when(service.plan(sql)).thenReturn(new QueryEndpoints(new Schema(List.of()), new Endpoint[0]))
                .thenThrow(CallStatus.INTERNAL.toRuntimeException());
        for (int attempt = 0; attempt < 4; attempt++) {
            assertTrue(metadata.applyAggregation(session(false), TABLE, aggregate, INPUTS, groups).isEmpty());
        }
        verify(service, org.mockito.Mockito.times(2)).plan(sql);
    }

    /** Checks that unsupported scans are declined before requesting tickets and authorization errors propagate. */
    @Test
    void declinesUnsupportedCompleteCounts() {
        FlightService service = mock(FlightService.class);
        FlightPartitioning partitioning = FlightPartitioning.fromProperties(Map.of(
                "flight.partition.table", "S.T", "flight.partition.predicates", "Key < 3;Key >= 3"));
        var partitioned = new FlightMetadata(service, "", null, partitioning, "S.T");
        var metadata = new FlightMetadata(service, "", null, FlightPartitioning.NONE, "S.T");
        var aggregate = List.of(count(List.of()));
        var group = List.of(List.<ColumnHandle>of(KEY));
        assertTrue(partitioned.applyAggregation(session(false), TABLE, aggregate, INPUTS, group).isEmpty());
        assertTrue(new FlightMetadata(service).applyAggregation(session(false), TABLE, aggregate, INPUTS, group).isEmpty());
        assertTrue(metadata.applyAggregation(session(false), TABLE, aggregate, INPUTS, List.of(List.of())).isEmpty());
        verifyNoInteractions(service);

        String sql = "/*+ complete_groups(Key) */ SELECT Key, COUNT(*) AS __flight_count_0 FROM S.T GROUP BY Key";
        when(service.plan(sql)).thenThrow(CallStatus.INTERNAL.toRuntimeException(),
                CallStatus.UNAUTHORIZED.toRuntimeException());
        assertTrue(metadata.applyAggregation(session(false), TABLE, aggregate, INPUTS, group).isEmpty());
        var denied = assertThrows(FlightRuntimeException.class,
                () -> metadata.applyAggregation(session(false), TABLE, aggregate, INPUTS, group));
        assertEquals(CallStatus.UNAUTHORIZED.code(), denied.status().code());
    }

    /** Checks integral SUM stays native in both modes, even alongside a supported COUNT. */
    @Test
    void leavesIntegralSumInTrino() {
        FlightService service = mock(FlightService.class);
        FlightMetadata metadata = new FlightMetadata(service, "", null, FlightPartitioning.NONE, "S.T");
        var groups = List.of(List.<ColumnHandle>of(KEY));
        for (Type type : List.of(BIGINT, io.trino.spi.type.IntegerType.INTEGER,
                io.trino.spi.type.SmallintType.SMALLINT, io.trino.spi.type.TinyintType.TINYINT)) {
            var input = new FlightColumnHandle("v", "V", type);
            var sum = aggregate("sum", BIGINT, "v", type);
            var assignments = Map.<String, ColumnHandle>of("v", input);
            var mixed = List.of(count(List.of()), sum);
            assertTrue(metadata.applyPartialAggregation(session(true), TABLE, mixed, assignments,
                    groups, List.of(BIGINT, BIGINT)).isEmpty());
            assertTrue(metadata.applyAggregation(session(false), TABLE, mixed, assignments, groups).isEmpty());
        }
        verifyNoInteractions(service);
    }

    /** Checks ungrouped counts and the default disabled setting. */
    @Test
    void buildsGlobalCountOnlyWhenEnabled() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        assertTrue(metadata.applyPartialAggregation(session(false), TABLE, List.of(count(List.of())),
                INPUTS, List.of(List.of()), List.of(BIGINT)).isEmpty());
        var result = metadata.applyPartialAggregation(session(true), TABLE, List.of(count(List.of())),
                INPUTS, List.of(List.of()), List.of(BIGINT)).orElseThrow();
        assertEquals("SELECT COUNT(*) AS __flight_count_0 FROM S.T",
                FlightQueries.select((FlightTableHandle) result.getHandle(), ""));
        assertEquals(result.getAssignments().getFirst().getColumn(),
                ((FlightTableHandle) result.getHandle()).columns().orElseThrow().getFirst());
    }

    /** Checks additional scalar inputs retain BIGINT count states and ordinary SQL. */
    @Test
    void acceptsAdditionalCountInputs() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        for (Type type : List.of(REAL, createDecimalType(9, 2), createDecimalType(18, 2),
                createDecimalType(19, 3), createDecimalType(38, 0), createDecimalType(38, 38), DATE,
                createTimestampType(0), createTimestampType(3), createTimestampType(6),
                createTimestampType(9), createTimestampType(12), VARBINARY)) {
            var column = new FlightColumnHandle("v", "V", type);
            var inputs = Map.<String, ColumnHandle>of("k", KEY, "v", column);
            for (List<ColumnHandle> keys : List.of(List.<ColumnHandle>of(), List.<ColumnHandle>of(KEY))) {
                var result = metadata.applyPartialAggregation(session(true), TABLE,
                        List.of(count(List.of(new Variable("v", type)))), inputs,
                        List.of(keys), List.of(BIGINT)).orElseThrow();
                var handle = (FlightTableHandle) result.getHandle();
                var specification = handle.aggregation().orElseThrow().aggregates().getFirst();
                assertEquals(BIGINT, result.getProjections().getFirst().getType());
                assertEquals(AggregateSpec.StateFormat.COUNT, specification.stateFormat());
                assertEquals(AggregateSpec.EmptyState.ZERO, specification.emptyState());
                assertEquals("SELECT " + (keys.isEmpty() ? "" : "Key, ")
                                + "COUNT(V) AS __flight_count_0 FROM S.T" + (keys.isEmpty() ? "" : " GROUP BY Key"),
                        FlightQueries.select(handle, ""));
            }
            assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                    List.of(count(List.of(new Variable("v", type)))), inputs,
                    List.of(List.of()), List.of(DOUBLE)).isEmpty(), type.toString());
            assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                    List.of(count(List.of(new Variable("v", type)))), inputs,
                    List.of(List.of(column)), List.of(BIGINT)).isEmpty(), type.toString());
        }
    }

    /** Checks COUNT still declines scalar and complex types outside its declared contract. */
    @Test
    void rejectsUnsupportedCountInputTypes() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        for (Type type : List.of(io.trino.spi.type.TimeType.createTimeType(6),
                io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType(3),
                new io.trino.spi.type.ArrayType(BIGINT),
                io.trino.spi.type.RowType.anonymous(List.of(BIGINT)))) {
            var column = new FlightColumnHandle("v", "V", type);
            assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                    List.of(count(List.of(new Variable("v", type)))), Map.of("v", column),
                    List.of(List.of()), List.of(BIGINT)).isEmpty(), type.toString());
        }
    }

    /** Checks unsupported computed inputs and distinct counts with masks remain native. */
    @Test
    void declinesComputedInputsAndAggregateMasks() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        var expression = new FlightColumnHandle("v", "v", BIGINT, false, "CAST(k AS BIGINT)");
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                List.of(aggregate("sum", BIGINT, "v", BIGINT)), Map.of("v", expression),
                List.of(List.of()), List.of(BIGINT)).isEmpty());
        var mask = new FlightColumnHandle("mask", "mask", io.trino.spi.type.BooleanType.BOOLEAN);
        var distinct = new AggregateFunction("count", BIGINT, List.of(new Variable("k", BIGINT)), List.of(), true,
                Optional.of(new Variable("mask", mask.type())));
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(distinct), Map.of("k", KEY, "mask", mask),
                List.of(List.of()), List.of(BIGINT)).isEmpty());
        assertTrue(!TABLE.supportsConditionalExpressionPushdown());
        for (Type type : List.of(io.trino.spi.type.CharType.createCharType(4), io.trino.spi.type.UuidType.UUID)) {
            var column = new FlightColumnHandle("v", "v", type);
            assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                    List.of(count(List.of(new Variable("v", type)))), Map.of("v", column),
                    List.of(List.of()), List.of(BIGINT)).isEmpty());
        }
    }

    /** Checks alias collisions with existing grouping columns. */
    @Test
    void avoidsCountAliasCollision() {
        FlightColumnHandle group = new FlightColumnHandle("__flight_count_0", "__flight_count_0", BIGINT);
        var result = new FlightMetadata(mock(FlightService.class)).applyPartialAggregation(session(true), TABLE,
                List.of(count(List.of())), Map.of("g", group), List.of(List.of(group)), List.of(BIGINT)).orElseThrow();
        assertEquals(new Variable("__flight_count_0_", BIGINT), result.getProjections().getFirst());
    }

    /** Checks all supported functions expose native states and physical Arrow expressions. */
    @Test
    void describesNumericAggregates() {
        FlightColumnHandle floating = new FlightColumnHandle("d", "D", DOUBLE);
        Type averageType = io.trino.spi.type.RowType.anonymous(List.of(DOUBLE, BIGINT));
        List<AggregateFunction> functions = List.of(
                aggregate("min", BIGINT, "k", BIGINT), aggregate("max", BIGINT, "k", BIGINT),
                aggregate("sum", DOUBLE, "d", DOUBLE),
                aggregate("avg", DOUBLE, "k", BIGINT), aggregate("avg", DOUBLE, "d", DOUBLE));
        var result = new FlightMetadata(mock(FlightService.class)).applyPartialAggregation(session(true), TABLE,
                functions, Map.of("k", KEY, "d", floating), List.of(List.of(KEY)),
                List.of(BIGINT, BIGINT, DOUBLE, averageType, averageType)).orElseThrow();
        FlightTableHandle handle = (FlightTableHandle) result.getHandle();
        assertEquals("SELECT Key, MIN(Key) AS __flight_min_0, MAX(Key) AS __flight_max_1, "
                + "SUM(D) AS __flight_sum_2, "
                + "SUM(CAST(Key AS DOUBLE)) AS __flight_avg_3_sum, COUNT(Key) AS __flight_avg_3_count, "
                + "SUM(D) AS __flight_avg_4_sum, COUNT(D) AS __flight_avg_4_count FROM S.T GROUP BY Key",
                FlightQueries.select(handle, ""));
        var specifications = handle.aggregation().orElseThrow().aggregates();
        assertEquals(AggregateSpec.StateFormat.SCALAR, specifications.get(2).stateFormat());
        assertEquals(AggregateSpec.EmptyState.NULL, specifications.get(0).emptyState());
        assertEquals(AggregateSpec.EmptyState.AVERAGE_ZERO, specifications.get(4).emptyState());
        assertEquals(averageType, result.getProjections().get(4).getType());
    }

    /** Checks all supported integer widths retain their extrema. */
    @Test
    void acceptsSupportedIntegerWidths() {
        for (Type type : List.of(BIGINT, io.trino.spi.type.IntegerType.INTEGER,
                io.trino.spi.type.SmallintType.SMALLINT, io.trino.spi.type.TinyintType.TINYINT)) {
            FlightColumnHandle input = new FlightColumnHandle("v", "V", type);
            Type averageType = io.trino.spi.type.RowType.anonymous(List.of(DOUBLE, BIGINT));
            var result = new FlightMetadata(mock(FlightService.class)).applyPartialAggregation(session(true), TABLE,
                    List.of(aggregate("min", type, "v", type), aggregate("max", type, "v", type),
                            aggregate("avg", DOUBLE, "v", type)),
                    Map.of("v", input), List.of(List.of()), List.of(type, type, averageType));
            assertTrue(result.isPresent(), type.toString());
        }
    }

    /** Checks AVG aliases cannot collide with a grouping column or another physical state. */
    @Test
    void avoidsAveragePhysicalAliasCollision() {
        FlightColumnHandle group = new FlightColumnHandle("group", "__flight_avg_0_sum", BIGINT);
        Type averageType = io.trino.spi.type.RowType.anonymous(List.of(DOUBLE, BIGINT));
        var result = new FlightMetadata(mock(FlightService.class)).applyPartialAggregation(session(true), TABLE,
                List.of(aggregate("avg", DOUBLE, "k", BIGINT)), Map.of("k", KEY),
                List.of(List.of(group)), List.of(averageType)).orElseThrow();
        assertEquals(new Variable("__flight_avg_0_", averageType), result.getProjections().getFirst());
    }

    /** Checks exact decimal extrema and floating MIN are accepted, with fallback for unsupported requests. */
    @Test
    void retainsSupportedExtremaAndRejectsServerExtensions() {
        for (Type type : List.of(REAL, DOUBLE, createDecimalType(9, 2), createDecimalType(18, 2),
                createDecimalType(19, 3), createDecimalType(38, 18), createDecimalType(38, 0))) {
            FlightColumnHandle column = new FlightColumnHandle("v", "V", type);
            for (String function : List.of("min", "max", "sum", "avg")) {
                boolean supported = type instanceof io.trino.spi.type.DecimalType
                        ? function.equals("min") || function.equals("max") : !function.equals("max");
                Type state = AggregateSpec.intermediateType(AggregateSpec.Function.valueOf(
                        function.toUpperCase(java.util.Locale.ROOT)), Optional.of(column)).orElseThrow();
                Type resultType = function.equals("sum") && type instanceof io.trino.spi.type.DecimalType decimal
                        ? createDecimalType(38, decimal.getScale()) : type;
                var result = new FlightMetadata(mock(FlightService.class)).applyPartialAggregation(session(true), TABLE,
                        List.of(aggregate(function, resultType, "v", type)), Map.of("v", column),
                        List.of(List.of()), List.of(state));
                assertEquals(supported, result.isPresent(), function + " " + type);
                if (supported && function.equals("min")) {
                    assertEquals("SELECT MIN(V) AS __flight_min_0 FROM S.T",
                            FlightQueries.select((FlightTableHandle) result.orElseThrow().getHandle(), ""));
                }
                if (supported && function.equals("sum")) {
                    assertEquals("SELECT SUM(V) AS __flight_sum_0 FROM S.T",
                            FlightQueries.select((FlightTableHandle) result.orElseThrow().getHandle(), ""));
                }
                if (supported && function.equals("avg")) {
                    assertEquals("SELECT SUM(V) AS __flight_avg_0_sum, COUNT(V) AS __flight_avg_0_count FROM S.T",
                            FlightQueries.select((FlightTableHandle) result.orElseThrow().getHandle(), ""));
                }
                if (!supported) {
                    assertTrue(new FlightMetadata(mock(FlightService.class)).applyPartialAggregation(session(true), TABLE,
                            List.of(count(List.of()), aggregate(function, resultType, "v", type)), Map.of("v", column),
                            List.of(List.of(KEY)), List.of(BIGINT, state)).isEmpty(), function + " " + type);
                }
            }
        }
    }

    /** Checks incompatible serializers and composite extrema retain the original plan. */
    @Test
    void rejectsIncompatibleNumericStates() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        for (Type type : List.of(VARCHAR, io.trino.spi.type.BooleanType.BOOLEAN, VARBINARY,
                io.trino.spi.type.CharType.createCharType(3), io.trino.spi.type.UuidType.UUID,
                new io.trino.spi.type.ArrayType(BIGINT),
                io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType(6))) {
            FlightColumnHandle column = new FlightColumnHandle("v", "V", type);
            for (String function : List.of("min", "max")) {
                assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                        List.of(aggregate(function, type, "v", type)), Map.of("v", column),
                        List.of(List.of()), List.of(type)).isEmpty());
            }
        }
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                List.of(aggregate("avg", DOUBLE, "k", BIGINT)), INPUTS, List.of(List.of()),
                List.of(io.trino.spi.type.RowType.anonymous(List.of(BIGINT, DOUBLE)))).isEmpty());
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE,
                List.of(aggregate("min", DOUBLE, "k", BIGINT)), INPUTS, List.of(List.of()), List.of(BIGINT)).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> new AggregateSpec(AggregateSpec.Function.AVG,
                Optional.of(KEY), new FlightColumnHandle("avg", "avg", DOUBLE)));
    }

    /**
     * Creates a unary aggregate request.
     *
     * @param name function name
     * @param output result type
     * @param input input variable
     * @param inputType input type
     * @return aggregate request
     */
    private static AggregateFunction aggregate(String name, Type output, String input, Type inputType) {
        return new AggregateFunction(name, output, List.of(new Variable(input, inputType)), List.of(), false, Optional.empty());
    }

    /** Checks unsupported functions, expressions, types and grouping sets. */
    @Test
    void rejectsUnsupportedContracts() {
        FlightMetadata metadata = new FlightMetadata(mock(FlightService.class));
        List<AggregateFunction> unsupported = List.of(
                new AggregateFunction("median", BIGINT, List.of(new Variable("k", BIGINT)), List.of(), false, Optional.empty()),
                new AggregateFunction("min", BIGINT, List.of(), List.of(), false, Optional.empty()),
                new AggregateFunction("sum", BIGINT, List.of(new Variable("v", VARCHAR)), List.of(), false, Optional.empty()),
                new AggregateFunction("count", BIGINT, List.of(new Variable("k", BIGINT)), List.of(), true, Optional.empty()),
                new AggregateFunction("count", BIGINT, List.of(), List.of(), false, Optional.of(new Variable("k", BIGINT))),
                new AggregateFunction("count", DOUBLE, List.of(), List.of(), false, Optional.empty()),
                count(List.of(new Variable("absent", BIGINT))),
                count(List.of(new Variable("k", VARCHAR))),
                count(List.of(new Variable("k", BIGINT), new Variable("v", VARCHAR))));
        for (AggregateFunction function : unsupported) {
            assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(function), INPUTS,
                    List.of(List.of(KEY)), List.of(BIGINT)).isEmpty(), function.toString());
        }
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(count(List.of())), INPUTS,
                List.of(List.of(KEY)), List.<Type>of(DOUBLE)).isEmpty());
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(count(List.of())), INPUTS,
                List.of(List.of(KEY)), List.of()).isEmpty());
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(count(List.of())), INPUTS,
                List.of(List.of(KEY), List.of()), List.of(BIGINT)).isEmpty());
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(), INPUTS,
                List.of(List.of(KEY)), List.of()).isEmpty());
        FlightColumnHandle floating = new FlightColumnHandle("f", "f", DOUBLE);
        assertTrue(metadata.applyPartialAggregation(session(true), TABLE, List.of(count(List.of())), INPUTS,
                List.of(List.of(floating)), List.of(BIGINT)).isEmpty());
    }
}
