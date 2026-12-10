package pro.surpin.data.arrowflight.trino.read;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.vector.BigIntVector;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pro.surpin.data.arrowflight.server.TestFlightServerHelper;
import pro.surpin.data.arrowflight.server.services.RuntimeFilters;
import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Checks late ticket augmentation against the production Flight decoder. */
@Tag("integration")
class FlightRuntimeFiltersTest {
    private static final FlightColumnHandle KEY = new FlightColumnHandle("k", "Key", BIGINT);
    private static final FlightSplit ORIGINAL = new FlightSplit(List.of("grpc://localhost:32010"), Any.pack(
            FlightSql.TicketStatementQuery.newBuilder().setStatementHandle(ByteString.copyFromUtf8("signed")).build()
    ).toByteArray());

    /** Keeps the serialized ticket, its statement handle and endpoint while appending ARF1. */
    @Test
    void preservesTicketAndAddsExactKeys() throws IOException {
        FlightSplit split = FlightRuntimeFilters.filteredSplit(ORIGINAL, List.of(KEY),
                complete(Domain.multipleValues(BIGINT, List.of(Long.MIN_VALUE, -7L, 3L, Long.MAX_VALUE))), true, false);
        assertEquals(ORIGINAL.uris(), split.uris());
        var decoded = decode(split);
        assertTrue(decoded.blooms().isEmpty());
        var exact = decoded.in().getFirst();
        assertEquals("Key", exact.column());
        assertArrayEquals(new long[] {Long.MIN_VALUE, -7, 3, Long.MAX_VALUE}, exact.values());
    }

    /** Checks ARF2 witnesses and every eligible key, including negative values. */
    @Test
    void bloomHasNoFalseNegativesAndRespectsLimits() throws IOException {
        List<Long> keys = LongStream.range(-2100, 2100).map(key -> key * 7).boxed().toList();
        DynamicFilter large = complete(Domain.multipleValues(BIGINT, keys));
        assertSame(ORIGINAL, FlightRuntimeFilters.filteredSplit(ORIGINAL, List.of(KEY), large, true, false));
        var decoded = decode(FlightRuntimeFilters.filteredSplit(ORIGINAL, List.of(KEY), large, false, true));
        assertTrue(decoded.in().isEmpty());
        var bloom = decoded.blooms().getFirst();
        assertEquals("Key", bloom.column());
        assertEquals(1, bloom.partitions().size());
        assertTrue(keys.stream().allMatch(bloom.partitions().getFirst()::mightContain));
        assertTrue(LongStream.rangeClosed(80001, 81001).anyMatch(key -> !bloom.partitions().getFirst().mightContain(key)));
        DynamicFilter oversize = complete(Domain.multipleValues(BIGINT,
                LongStream.range(0, 65_537).map(key -> key * 7).boxed().toList()));
        assertSame(ORIGINAL, FlightRuntimeFilters.filteredSplit(ORIGINAL, List.of(KEY), oversize, true, true));
    }

    /** Preserves the original ticket for empty column sets, null-aware domains, ranges and unsupported types. */
    @Test
    void skipsUnsupportedDomains() {
        var range = Domain.create(ValueSet.ofRanges(Range.range(BIGINT, -7L, true, 12L, true)), false);
        for (Domain domain : List.of(range, Domain.all(BIGINT), Domain.onlyNull(BIGINT),
                Domain.singleValue(BIGINT, 7L, true), Domain.notNull(VARCHAR))) {
            assertSame(ORIGINAL, FlightRuntimeFilters.filteredSplit(ORIGINAL, List.of(KEY), complete(domain), true, true));
        }
        assertSame(ORIGINAL, FlightRuntimeFilters.filteredSplit(ORIGINAL, List.of(), complete(
                Domain.singleValue(BIGINT, 7L)), true, true));
    }

    /** Samples on first read, keeps a single stream and closes its delegate once. */
    @Test
    void opensOnceAndClosesTheStream() throws IOException {
        FlightService service = mock(FlightService.class);
        FlightService.BatchReader delegate = mock(FlightService.BatchReader.class);
        DynamicFilter filter = mock(DynamicFilter.class);
        when(service.read(any())).thenAnswer(call -> {
            assertSame(ORIGINAL, call.getArgument(0));
            return delegate;
        });
        when(delegate.next()).thenReturn(true, false);
        try (var reader = FlightRuntimeFilters.open(service, ORIGINAL, List.of(KEY), filter, true, true)) {
            verifyNoInteractions(service, filter);
            assertTrue(reader.next());
            when(filter.isComplete()).thenReturn(true);
            when(filter.getCurrentPredicate()).thenReturn(TupleDomain.withColumnDomains(Map.of(KEY, Domain.singleValue(BIGINT, 3L))));
            assertFalse(reader.next());
        }
        verify(service).read(any());
        verify(delegate).close();
    }

    /** Avoids opening a stream for an empty complete filter or a reader closed before use. */
    @Test
    void skipsEmptyAndClosedReaders() throws IOException {
        FlightService service = mock(FlightService.class);
        DynamicFilter filter = mock(DynamicFilter.class);
        when(filter.isComplete()).thenReturn(true);
        when(filter.getCurrentPredicate()).thenReturn(TupleDomain.none());
        try (var reader = FlightRuntimeFilters.open(service, ORIGINAL, List.of(KEY), filter, true, true)) {
            assertFalse(reader.next());
        }
        var closed = FlightRuntimeFilters.open(service, ORIGINAL, List.of(KEY), filter, true, true);
        closed.close();
        assertFalse(closed.next());
        verifyNoInteractions(service);
    }

    /** Opens the original signed ticket and its augmented copies against a live Flight server. */
    @Test
    void serverAppliesExactAndBloomFilters(@TempDir Path data) throws Exception {
        Path file = Files.createDirectories(data.resolve("bench/keys")).resolve("input.parquet");
        try (var connection = DriverManager.getConnection("jdbc:duckdb:"); var statement = connection.createStatement()) {
            statement.execute("COPY (SELECT i AS \"Key\" FROM range(-6000, 6000) t(i)) TO '"
                    + file.toString().replace("'", "''") + "' (FORMAT PARQUET)");
        }
        try (var server = TestFlightServerHelper.builder().dataDir(data.toString()).start()) {
            var planned = server.sqlClient().execute("SELECT \"Key\" FROM bench.keys");
            assertEquals(1, planned.getEndpoints().size());
            byte[] ticket = planned.getEndpoints().getFirst().getTicket().getBytes();
            var base = new FlightSplit(ORIGINAL.uris(), ticket);
            List<Long> raw = read(server, base);
            assertEquals(12_000, raw.size());
            List<Long> exact = read(server, FlightRuntimeFilters.filteredSplit(base, List.of(KEY),
                    complete(Domain.multipleValues(BIGINT, List.of(-7L, 3L))), true, false));
            assertEquals(List.of(-7L, 3L), exact.stream().sorted().toList());

            List<Long> large = LongStream.range(-2100, 2100).map(value -> value * 2).boxed().toList();
            Set<Long> keys = Set.copyOf(large);
            List<Long> candidates = read(server, FlightRuntimeFilters.filteredSplit(base, List.of(KEY),
                    complete(Domain.multipleValues(BIGINT, large)), false, true));
            assertTrue(candidates.size() < raw.size());
            assertEquals(raw.stream().filter(keys::contains).sorted().toList(),
                    candidates.stream().filter(keys::contains).sorted().toList());
            System.out.printf("Flight DoGet rows raw=%d IN=%d Bloom=%d matches=%d%n",
                    raw.size(), exact.size(), candidates.size(), large.size());
        }
    }

    /** Reads physical rows from the exact ticket bytes supplied by the connector. */
    private static List<Long> read(TestFlightServerHelper server, FlightSplit split) throws Exception {
        List<Long> rows = new ArrayList<>();
        try (var stream = server.sqlClient().getStream(new Ticket(split.ticket()))) {
            while (stream.next()) {
                var vector = (BigIntVector) stream.getRoot().getVector(0);
                for (int index = 0; index < vector.getValueCount(); index++) {
                    rows.add(vector.get(index));
                }
            }
        }
        return rows;
    }

    /** Parses the same outer field used by the server, after checking the original bytes. */
    private static RuntimeFilters decode(FlightSplit split) throws IOException {
        assertArrayEquals(ORIGINAL.ticket(), Arrays.copyOf(split.ticket(), ORIGINAL.ticket().length));
        Any envelope = Any.parseFrom(split.ticket());
        assertEquals(Any.parseFrom(ORIGINAL.ticket()).getValue(), envelope.getValue());
        return RuntimeFilters.decode(envelope.getUnknownFields().getField(15).getLengthDelimitedList().getFirst().toByteArray());
    }

    /** Supplies a complete mock domain for the physical key. */
    private static DynamicFilter complete(Domain domain) {
        DynamicFilter filter = mock(DynamicFilter.class);
        when(filter.isComplete()).thenReturn(true);
        when(filter.getCurrentPredicate()).thenReturn(TupleDomain.withColumnDomains(Map.of(KEY, domain)));
        return filter;
    }
}
