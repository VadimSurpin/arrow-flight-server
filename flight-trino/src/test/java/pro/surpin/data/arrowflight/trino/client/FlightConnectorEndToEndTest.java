package pro.surpin.data.arrowflight.trino.client;

import pro.surpin.data.arrowflight.trino.FlightPlugin;
import pro.surpin.data.arrowflight.trino.metadata.FlightTransactionHandle;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.VarcharType;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightServerMiddleware;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.FlightSqlProducer;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

/** Runs the connector against an in-process Flight SQL server. */
@Tag("unit")
class FlightConnectorEndToEndTest {
    private static final Schema ORDERS = new Schema(List.of(
            new Field("ID", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("Name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)));
    private static final ConnectorSession SESSION = mock(ConnectorSession.class);

    private BufferAllocator allocator;
    private FlightServer server;
    private String statisticsBody = "{\"rows\":2,\"columns\":{}}";
    private int statisticsResultCount = 1;
    private org.apache.arrow.flight.CallStatus statisticsFailure;
    private final List<com.fasterxml.jackson.databind.JsonNode> statisticsRequests = new ArrayList<>();
    private final List<String> queries = new CopyOnWriteArrayList<>();
    private final List<List<String>> routingHeaders = new CopyOnWriteArrayList<>();

    @BeforeEach
    void startServer() throws Exception {
        allocator = new RootAllocator();
        server = FlightServer.builder(allocator, Location.forGrpcInsecure("localhost", 0), new Producer())
                .middleware(FlightServerMiddleware.Key.of("capture-routing"), (info, headers, context) -> {
                    routingHeaders.add(java.util.Arrays.asList(headers.get("schema"),
                            headers.get("routing_tag"), headers.get("routing_queue")));
                    return mock(FlightServerMiddleware.class);
                }).build();
        server.start();
    }

    @AfterEach
    void stopServer() throws Exception {
        server.close();
        allocator.close();
    }

    private Connector connector() {
        return connector(Map.of());
    }

    /**
     * Creates a connector with extra catalog properties.
     * @param extra additional properties
     * @return connector
     */
    private Connector connector(Map<String, String> extra) {
        ConnectorFactory factory = new FlightPlugin().getConnectorFactories().iterator().next();
        assertEquals("arrow_flight", new ConnectorName(factory.getName()).toString());
        Map<String, String> properties = new java.util.HashMap<>(Map.of(
                "flight.host", "localhost",
                "flight.port", String.valueOf(server.getPort()),
                "flight.bearer-token", "token",
                "flight.max-retries", "0"));
        properties.putAll(extra);
        return factory.create("flight", properties, mock(ConnectorContext.class));
    }

    /** Checks configured routing headers reach the Flight server over gRPC. */
    @Test
    void sendsRoutingHeaders() {
        Connector connector = connector(Map.of("flight.default-schema", "sales", "flight.routing.tag", "analytics",
                "flight.routing.queue", "batch"));
        try {
            connector.getMetadata(SESSION, FlightTransactionHandle.INSTANCE).listSchemaNames(SESSION);
            org.junit.jupiter.api.Assertions.assertFalse(routingHeaders.isEmpty());
            for (List<String> headers : routingHeaders) {
                assertEquals(List.of("sales", "analytics", "batch"), headers);
            }
        } finally {
            connector.shutdown();
        }
    }

    /**
     * Checks discovery and scans with table schemas encoded as Arrow IPC messages.
     *
     * @throws Exception if discovery or scanning fails
     */
    @Test
    void readsFilteredProjectionFromAllEndpoints() throws Exception {
        Connector connector = connector();
        try {
            ConnectorMetadata metadata = connector.getMetadata(SESSION, FlightTransactionHandle.INSTANCE);
            assertEquals(List.of("sales"), metadata.listSchemaNames(SESSION));
            assertEquals(List.of(new SchemaTableName("sales", "orders")),
                    metadata.listTables(SESSION, java.util.Optional.of("sales")));

            ConnectorTableHandle table = metadata.getTableHandle(SESSION, new SchemaTableName("sales", "orders"));
            Map<String, ColumnHandle> columns = metadata.getColumnHandles(SESSION, table);
            ColumnHandle id = columns.get("id");
            ColumnHandle name = columns.get("name");
            List<ConnectorExpression> projections = List.of(
                    new Variable("name", VarcharType.VARCHAR), new Variable("id", BigintType.BIGINT));
            table = metadata.applyProjection(SESSION, table, projections, Map.of("name", name, "id", id))
                    .orElseThrow().getHandle();
            TupleDomain<ColumnHandle> filter = TupleDomain.withColumnDomains(
                    Map.of(id, Domain.multipleValues(BigintType.BIGINT, List.of(1L, 2L))));
            table = metadata.applyFilter(SESSION, table, new Constraint(filter)).orElseThrow().getHandle();

            ConnectorSplitSource source = connector.getSplitManager().getSplits(FlightTransactionHandle.INSTANCE,
                    SESSION, table, DynamicFilter.EMPTY, Constraint.alwaysTrue());
            List<ConnectorSplit> splits = source.getNextBatch(10).get().getSplits();
            assertEquals(2, splits.size());
            String query = queries.getFirst();
            assertEquals(true, query.equals("select Name,ID from sales.Orders where ID in (1,2)")
                    || query.equals("select ID,Name from sales.Orders where ID in (1,2)"), query);

            List<String> rows = new ArrayList<>();
            for (ConnectorSplit split : splits) {
                try (ConnectorPageSource pages = connector.getPageSourceProvider().createPageSource(
                        FlightTransactionHandle.INSTANCE, SESSION, split, table, List.of(id, name),
                        DynamicFilter.EMPTY)) {
                    for (Page page = pages.getNextPage(); page != null; page = pages.getNextPage()) {
                        for (int row = 0; row < page.getPositionCount(); row++) {
                            rows.add(BigintType.BIGINT.getLong(page.getBlock(0), row) + ":"
                                    + VarcharType.VARCHAR.getSlice(page.getBlock(1), row).toStringUtf8());
                        }
                    }
                }
            }
            assertEquals(List.of("1:first", "2:second"), rows);
        } finally {
            connector.shutdown();
        }
    }

    /** Checks the server's table-statistics action needs no execution planning. */
    @Test
    void readsMainTableStatisticsWithoutPlanningScans() {
        Connector connector = connector();
        try {
            ConnectorMetadata metadata = connector.getMetadata(SESSION, FlightTransactionHandle.INSTANCE);
            ConnectorTableHandle table = metadata.getTableHandle(SESSION, new SchemaTableName("sales", "orders"));
            assertEquals(2.0, metadata.getTableStatistics(SESSION, table).getRowCount().getValue());
            assertEquals(List.of(), queries);
            assertEquals(1, statisticsRequests.size());
            assertEquals("sales", statisticsRequests.getFirst().path("schema").asText());
            assertEquals("Orders", statisticsRequests.getFirst().path("table").asText());
            var columns = statisticsRequests.getFirst().path("columns");
            assertEquals(2, columns.size());
            assertEquals("ID", columns.get(0).asText());
            assertEquals("Name", columns.get(1).asText());
        } finally {
            connector.shutdown();
        }
    }

    /** Checks unavailable or invalid estimates do not become fabricated row counts. */
    @Test
    void keepsUnavailableTableStatisticsUnknown() {
        var config = new pro.surpin.data.arrowflight.client.Configuration("localhost", server.getPort(), "", "", "token");
        config.setMaxRetries(0);
        try (var service = new CoreFlightService(config)) {
            for (var status : List.of(org.apache.arrow.flight.CallStatus.UNIMPLEMENTED,
                    org.apache.arrow.flight.CallStatus.NOT_FOUND)) {
                statisticsFailure = status;
                assertEquals(-1L, service.estimate("sales", "Orders"));
            }
            statisticsFailure = null;
            for (String body : List.of("{}", "{\"rows\":-1}", "{\"rows\":1.5}",
                    "{\"rows\":\"2\"}", "{\"rows\":9223372036854775808}")) {
                statisticsBody = body;
                assertEquals(-1L, service.estimate("sales", "Orders"), body);
            }
            statisticsFailure = org.apache.arrow.flight.CallStatus.UNAUTHORIZED;
            org.junit.jupiter.api.Assertions.assertThrows(org.apache.arrow.flight.FlightRuntimeException.class,
                    () -> service.estimate("sales", "Orders"));
        }
    }

    /** Checks named columns and pending NDV without planning a scan. */
    @Test
    void readsSelectedColumnStatistics() {
        var config = new pro.surpin.data.arrowflight.client.Configuration("localhost", server.getPort(), "", "", "token");
        config.setMaxRetries(0);
        statisticsBody = """
                {"rows":2,"columns":{"ID":{"ndv":null,"nulls":0,"futureField":true}},"futureField":true}
                """;
        try (var service = new CoreFlightService(config)) {
            var result = service.tableStatistics("sales", "Orders", List.of("ID")).orElseThrow();
            assertEquals(java.util.OptionalLong.of(2), result.rows());
            assertEquals(java.util.OptionalLong.empty(), result.columns().get("ID").ndv());
            assertEquals(java.util.OptionalLong.of(0), result.columns().get("ID").nulls());
            assertEquals(1, statisticsRequests.size());
            var request = statisticsRequests.getFirst().path("columns");
            assertEquals(1, request.size());
            assertEquals("ID", request.get(0).asText());
            assertEquals(List.of(), queries);
        }
    }

    /** Checks empty, invalid, and unauthorized statistics responses. */
    @Test
    void distinguishesMissingStatisticsFromErrors() {
        var config = new pro.surpin.data.arrowflight.client.Configuration("localhost", server.getPort(), "", "", "token");
        config.setMaxRetries(0);
        try (var service = new CoreFlightService(config)) {
            statisticsResultCount = 0;
            assertEquals(java.util.Optional.empty(), service.tableStatistics("sales", "Orders", List.of("ID")));
            statisticsResultCount = 2;
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                    () -> service.tableStatistics("sales", "Orders", List.of("ID")));
            statisticsResultCount = 1;
            statisticsBody = "{";
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                    () -> service.tableStatistics("sales", "Orders", List.of("ID")));
            statisticsFailure = org.apache.arrow.flight.CallStatus.UNAUTHORIZED;
            var error = org.junit.jupiter.api.Assertions.assertThrows(org.apache.arrow.flight.FlightRuntimeException.class,
                    () -> service.tableStatistics("sales", "Orders", List.of("ID")));
            assertEquals(org.apache.arrow.flight.CallStatus.UNAUTHORIZED.code(), error.status().code());
            assertEquals(List.of(), queries);
        }
    }

    @Test
    void shutdownWithoutUseDoesNotConnect() {
        connector().shutdown();
        assertEquals(List.of(), queries);
    }

    /** Minimal Flight SQL server with one table spread over two endpoints. */
    private final class Producer extends NoOpFlightSqlProducer {
        @Override
        public void doAction(CallContext context, org.apache.arrow.flight.Action action,
                StreamListener<org.apache.arrow.flight.Result> listener) {
            if (!action.getType().equals("arrowflight.table_statistics")) {
                super.doAction(context, action, listener);
                return;
            }
            if (statisticsFailure != null) {
                listener.onError(statisticsFailure.toRuntimeException());
                return;
            }
            try {
                statisticsRequests.add(new com.fasterxml.jackson.databind.ObjectMapper().readTree(action.getBody()));
                for (int i = 0; i < statisticsResultCount; i++) {
                    listener.onNext(new org.apache.arrow.flight.Result(bytes(statisticsBody)));
                }
                listener.onCompleted();
            } catch (IOException e) {
                listener.onError(e);
            }
        }

        private FlightInfo info(Message command, FlightDescriptor descriptor, Schema schema) {
            Ticket ticket = new Ticket(Any.pack(command).toByteArray());
            return new FlightInfo(schema, descriptor, List.of(new FlightEndpoint(ticket)), -1, -1);
        }

        @Override
        public FlightInfo getFlightInfoSchemas(FlightSql.CommandGetDbSchemas request, CallContext context,
                                               FlightDescriptor descriptor) {
            return info(request, descriptor, FlightSqlProducer.Schemas.GET_SCHEMAS_SCHEMA);
        }

        @Override
        public void getStreamSchemas(FlightSql.CommandGetDbSchemas command, CallContext context,
                                     ServerStreamListener listener) {
            try (VectorSchemaRoot root = VectorSchemaRoot.create(FlightSqlProducer.Schemas.GET_SCHEMAS_SCHEMA,
                    allocator)) {
                ((VarCharVector) root.getVector("db_schema_name")).setSafe(0, bytes("sales"));
                root.setRowCount(1);
                listener.start(root);
                listener.putNext();
                listener.completed();
            }
        }

        @Override
        public FlightInfo getFlightInfoTables(FlightSql.CommandGetTables request, CallContext context,
                                              FlightDescriptor descriptor) {
            return info(request, descriptor, FlightSqlProducer.Schemas.GET_TABLES_SCHEMA);
        }

        @Override
        public void getStreamTables(FlightSql.CommandGetTables command, CallContext context,
                                    ServerStreamListener listener) {
            try (VectorSchemaRoot root = VectorSchemaRoot.create(FlightSqlProducer.Schemas.GET_TABLES_SCHEMA,
                    allocator)) {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                try (WriteChannel channel = new WriteChannel(Channels.newChannel(output))) {
                    MessageSerializer.serialize(channel, ORDERS, IpcOption.DEFAULT);
                }
                byte[] schemaBytes = output.toByteArray();
                String[][] tables = {{"sales", "Orders"}, {"other", "Secret"}};
                for (int row = 0; row < tables.length; row++) {
                    ((VarCharVector) root.getVector("db_schema_name")).setSafe(row, bytes(tables[row][0]));
                    ((VarCharVector) root.getVector("table_name")).setSafe(row, bytes(tables[row][1]));
                    ((VarCharVector) root.getVector("table_type")).setSafe(row, bytes("TABLE"));
                    ((VarBinaryVector) root.getVector("table_schema")).setSafe(row, schemaBytes);
                }
                root.setRowCount(tables.length);
                listener.start(root);
                listener.putNext();
                listener.completed();
            } catch (IOException e) {
                listener.error(e);
            }
        }

        @Override
        public FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery command, CallContext context,
                                                 FlightDescriptor descriptor) {
            queries.add(command.getQuery());
            List<FlightEndpoint> endpoints = new ArrayList<>();
            for (int part = 0; part < 2; part++) {
                FlightSql.TicketStatementQuery ticket = FlightSql.TicketStatementQuery.newBuilder()
                        .setStatementHandle(ByteString.copyFromUtf8(String.valueOf(part + 1))).build();
                endpoints.add(new FlightEndpoint(new Ticket(Any.pack(ticket).toByteArray())));
            }
            return new FlightInfo(ORDERS, descriptor, endpoints, -1, -1);
        }

        @Override
        public void getStreamStatement(FlightSql.TicketStatementQuery ticket, CallContext context,
                                       ServerStreamListener listener) {
            long id = Long.parseLong(ticket.getStatementHandle().toStringUtf8());
            try (VectorSchemaRoot root = VectorSchemaRoot.create(ORDERS, allocator)) {
                ((BigIntVector) root.getVector("ID")).setSafe(0, id);
                ((VarCharVector) root.getVector("Name")).setSafe(0, bytes(id == 1 ? "first" : "second"));
                root.setRowCount(1);
                listener.start(root);
                listener.putNext();
                listener.completed();
            }
        }

        private byte[] bytes(String text) {
            return text.getBytes(StandardCharsets.UTF_8);
        }
    }
}
