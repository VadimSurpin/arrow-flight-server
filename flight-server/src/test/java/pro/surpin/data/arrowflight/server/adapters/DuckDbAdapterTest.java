package pro.surpin.data.arrowflight.server.adapters;

import pro.surpin.data.arrowflight.server.model.AppConfig;
import pro.surpin.data.arrowflight.server.services.ParquetQueryParser;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Tests DuckDB SQL helpers, connection setup, and Flight backpressure handling. */
@Tag("unit")
class DuckDbAdapterTest {

    /** Verifies scan admission rejects excess work and cancellation releases its permit. */
    @Test
    void scanAdmissionAndCancellationReleaseCapacity() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener = mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<Runnable> cancelHandler = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        when(listener.isCancelled()).thenAnswer(ignored -> cancelled.get());
        doAnswer(invocation -> {
            cancelHandler.set(invocation.getArgument(0));
            return null;
        }).when(listener).setOnCancelHandler(any(Runnable.class));
        doAnswer(invocation -> {
            started.countDown();
            return null;
        }).when(listener).start(any(VectorSchemaRoot.class));

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool, 1, 25)) {
            Future<Void> first = caller.submit(() -> {
                adapter.streamSql(allocator, "SELECT range AS id FROM range(0, 5)", listener, true);
                return null;
            });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            FlightRuntimeException full = assertThrows(FlightRuntimeException.class,
                    () -> adapter.streamSql(allocator, "SELECT 1", mock(FlightProducer.ServerStreamListener.class),
                            true));
            assertEquals(FlightStatusCode.RESOURCE_EXHAUSTED, full.status().code());
            cancelled.set(true);
            cancelHandler.get().run();
            java.util.concurrent.ExecutionException failure = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> first.get(5, TimeUnit.SECONDS));
            assertEquals(FlightStatusCode.CANCELLED,
                    assertInstanceOf(FlightRuntimeException.class, failure.getCause()).status().code());
            FlightProducer.ServerStreamListener next = mock(FlightProducer.ServerStreamListener.class);
            when(next.isReady()).thenReturn(true);
            adapter.streamSql(allocator, "SELECT 1 AS id", next, true);
        } finally {
            caller.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    /** Verifies least recently used statements close when the per-thread cache fills. */
    @Test
    void statementCacheEvictsAndClosesLeastRecentlyUsedStatement() throws Exception {
        DuckDbAdapter.StatementCache cache = new DuckDbAdapter.StatementCache(2);
        PreparedStatement first = mock(PreparedStatement.class);
        PreparedStatement second = mock(PreparedStatement.class);
        PreparedStatement third = mock(PreparedStatement.class);

        cache.put("first", first);
        cache.put("second", second);
        cache.get("first");
        cache.put("third", third);

        assertEquals(2, cache.size());
        assertFalse(cache.containsKey("second"));
        verify(second).close();
        verify(first, never()).close();
        verify(third, never()).close();
    }

    @Test
    void sqlStringLiteralNormal() {
        assertEquals("'hello'", DuckDbAdapter.sqlStringLiteral("hello"));
    }

    @Test
    void sqlStringLiteralEscapesSingleQuote() {
        assertEquals("'it''s'", DuckDbAdapter.sqlStringLiteral("it's"));
    }

    @Test
    void sqlStringLiteralEmpty() {
        assertEquals("''", DuckDbAdapter.sqlStringLiteral(""));
    }

    @Test
    void quoteIdentifierNormal() {
        assertEquals("\"table_name\"", DuckDbAdapter.quoteIdentifier("table_name"));
    }

    @Test
    void quoteIdentifierEscapesDoubleQuote() {
        assertEquals("\"col\"\"name\"", DuckDbAdapter.quoteIdentifier("col\"name"));
    }

    @Test
    void readParquetFromClauseSingleFile() {
        String result = DuckDbAdapter.readParquetFromClause(List.of("/data/file.parquet"));
        assertEquals("read_parquet(['/data/file.parquet'])", result);
    }

    @Test
    void readParquetFromClauseMultipleFiles() {
        String result = DuckDbAdapter.readParquetFromClause(
                List.of("/data/a.parquet", "/data/b.parquet"));
        assertEquals("read_parquet(['/data/a.parquet', '/data/b.parquet'])", result);
    }

    @Test
    void readParquetFromClauseEmpty() {
        String result = DuckDbAdapter.readParquetFromClause(List.of());
        assertEquals("read_parquet([])", result);
    }

    /** Verifies readiness changes cannot be lost before handler registration. */
    @Test
    void listenerReadinessChangeDoesNotWaitForTimeout() throws Exception {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean ready = new AtomicBoolean();
        when(listener.isReady()).thenAnswer(invocation -> ready.get());
        doAnswer(invocation -> {
            ready.set(true);
            return null;
        }).when(listener).setOnReadyHandler(any(Runnable.class));

        assertTimeoutPreemptively(Duration.ofSeconds(1),
                () -> assertDoesNotThrow(
                        () -> DuckDbAdapter.awaitListenerReady(listener, 200)));
        verify(listener).setOnReadyHandler(any(Runnable.class));
    }

    /** Verifies polling observes readiness when Arrow never invokes its callback. */
    @Test
    void listenerReadinessWithoutCallbackIsPolled() throws Exception {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean ready = new AtomicBoolean();
        CountDownLatch handlerRegistered = new CountDownLatch(1);
        when(listener.isReady()).thenAnswer(invocation -> ready.get());
        doAnswer(invocation -> {
            handlerRegistered.countDown();
            return null;
        }).when(listener).setOnReadyHandler(any(Runnable.class));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Void> result = executor.submit(() -> {
                DuckDbAdapter.awaitListenerReady(listener, 500);
                return null;
            });
            assertTrue(handlerRegistered.await(1, TimeUnit.SECONDS));
            ready.set(true);
            assertNull(result.get(1, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }

    /** Verifies a readiness signal received before waiting remains observable. */
    @Test
    void listenerReadinessSignalBeforeWaitIsRetained() {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean ready = new AtomicBoolean();
        AtomicInteger readinessChecks = new AtomicInteger();
        when(listener.isReady()).thenAnswer(invocation ->
                readinessChecks.getAndIncrement() > 0 && ready.get());
        doAnswer(invocation -> {
            ready.set(true);
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(listener).setOnReadyHandler(any(Runnable.class));

        assertTimeoutPreemptively(Duration.ofSeconds(1), () ->
                assertDoesNotThrow(
                        () -> DuckDbAdapter.awaitListenerReady(listener, 200)));
    }

    /** Verifies a spurious wake-up cannot release a non-ready listener. */
    @Test
    void listenerSpuriousWakeupKeepsWaiting() throws Exception {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean ready = new AtomicBoolean();
        AtomicReference<Runnable> readyHandler = new AtomicReference<>();
        CountDownLatch handlerRegistered = new CountDownLatch(1);
        when(listener.isReady()).thenAnswer(invocation -> ready.get());
        doAnswer(invocation -> {
            readyHandler.set(invocation.getArgument(0));
            handlerRegistered.countDown();
            return null;
        }).when(listener).setOnReadyHandler(any(Runnable.class));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Void> result = executor.submit(() -> {
                DuckDbAdapter.awaitListenerReady(listener, 500);
                return null;
            });
            assertTrue(handlerRegistered.await(1, TimeUnit.SECONDS));
            readyHandler.get().run();
            assertThrows(TimeoutException.class,
                    () -> result.get(50, TimeUnit.MILLISECONDS));

            ready.set(true);
            readyHandler.get().run();
            assertNull(result.get(1, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }

    /** Verifies cancellation releases a signalled waiter without sending data. */
    @Test
    void listenerCancellationStopsWaiting() throws Exception {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<Runnable> cancelHandler = new AtomicReference<>();
        CountDownLatch cancelHandlerRegistered = new CountDownLatch(1);
        when(listener.isCancelled()).thenAnswer(invocation -> cancelled.get());
        doAnswer(invocation -> {
            cancelHandler.set(invocation.getArgument(0));
            cancelHandlerRegistered.countDown();
            return null;
        }).when(listener).setOnCancelHandler(any(Runnable.class));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Void> result = executor.submit(() -> {
                DuckDbAdapter.awaitListenerReady(listener, 500);
                return null;
            });
            assertTrue(cancelHandlerRegistered.await(1, TimeUnit.SECONDS));
            cancelled.set(true);
            cancelHandler.get().run();
            java.util.concurrent.ExecutionException exception = assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            FlightRuntimeException cause = assertInstanceOf(
                    FlightRuntimeException.class, exception.getCause());
            assertEquals(FlightStatusCode.CANCELLED, cause.status().code());
        } finally {
            executor.shutdownNow();
        }
    }

    /** Verifies an absent readiness signal is bounded by configured timeout. */
    @Test
    void listenerWithoutSignalTimesOut() {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);

        FlightRuntimeException exception = assertTimeoutPreemptively(
                Duration.ofSeconds(1), () -> assertThrows(FlightRuntimeException.class,
                        () -> DuckDbAdapter.awaitListenerReady(listener, 25)));
        assertEquals(FlightStatusCode.TIMED_OUT, exception.status().code());
    }

    /** Verifies non-positive readiness timeouts fail before waiting. */
    @Test
    void listenerRejectsNonPositiveTimeout() {
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);

        assertThrows(IllegalArgumentException.class,
                () -> DuckDbAdapter.awaitListenerReady(listener, 0));
    }

    @Test
    void ignoresHdfsOptionsWhenExtensionIsNotConfigured() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 4096, 1, 131072, 1, 1, 1,
                null, false, null, null,
                "true", "/var/lib/hadoop-hdfs/socket/dn_socket", null,
                false, 2_147_483_648L, 1048576, 67108864, 60000L, "/data/parquet", null,
                32010, 5701, 60,
                3, 1000, 30000);

        try {
            DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool);
            try (Connection connection = adapter.connection()) {
                assertFalse(connection.isClosed());
            }
        } finally {
            ioPool.shutdownNow();
        }
    }

    /** Verifies DuckDB results are streamed through the Flight listener. */
    @Test
    void streamSqlDeliversDuckDbRowsToFlight() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 1, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        AtomicReference<VectorSchemaRoot> rootRef = new AtomicReference<>();
        AtomicInteger rows = new AtomicInteger();
        doAnswer(invocation -> {
            rootRef.set(invocation.getArgument(0));
            return null;
        }).when(listener).start(any(VectorSchemaRoot.class));
        when(listener.isReady()).thenReturn(true);
        doAnswer(invocation -> {
            rows.addAndGet(rootRef.get().getRowCount());
            return null;
        }).when(listener).putNext();

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            adapter.streamSql(allocator,
                    "SELECT range AS id FROM range(0, 5)", listener, true);
        } finally {
            ioPool.shutdownNow();
        }

        assertEquals(5, rows.get());
        verify(listener).start(any(VectorSchemaRoot.class));
    }

    /** Verifies cancellation after a batch prevents the next batch from being produced. */
    @Test
    void cancellationBetweenBatchesStopsStream() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener = mock(FlightProducer.ServerStreamListener.class);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicInteger batches = new AtomicInteger();
        when(listener.isReady()).thenReturn(true);
        when(listener.isCancelled()).thenAnswer(ignored -> cancelled.get());
        doAnswer(invocation -> {
            batches.incrementAndGet();
            cancelled.set(true);
            return null;
        }).when(listener).putNext();

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            FlightRuntimeException failure = assertThrows(FlightRuntimeException.class,
                    () -> adapter.streamSql(allocator, "SELECT range AS id FROM range(0, 10)", listener, true));
            assertEquals(FlightStatusCode.CANCELLED, failure.status().code());
            assertEquals(1, batches.get());
        } finally {
            ioPool.shutdownNow();
        }
    }

    /**
     * Verifies no prepared statement is kept after a stream by default: every cached statement holds its plan, and a
     * workload with many different queries (TPC-DS) filled DuckDB's memory limit with them.
     */
    @Test
    void statementsAreNotCachedByDefault() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 1, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener = mock(FlightProducer.ServerStreamListener.class);
        AtomicReference<VectorSchemaRoot> rootRef = new AtomicReference<>();
        doAnswer(invocation -> {
            rootRef.set(invocation.getArgument(0));
            return null;
        }).when(listener).start(any(VectorSchemaRoot.class));
        when(listener.isReady()).thenReturn(true);

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            adapter.streamSql(allocator, "SELECT range AS id FROM range(0, 5)", listener, true);
            assertEquals(0, adapter.cachedStatements());
        } finally {
            ioPool.shutdownNow();
        }
    }

    /** Verifies the property turns the cache on. */
    @Test
    void statementCachePropertyKeepsStatements() throws Exception {
        System.setProperty("duckDbStatementCache", "4");
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 1, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener = mock(FlightProducer.ServerStreamListener.class);
        AtomicReference<VectorSchemaRoot> rootRef = new AtomicReference<>();
        doAnswer(invocation -> {
            rootRef.set(invocation.getArgument(0));
            return null;
        }).when(listener).start(any(VectorSchemaRoot.class));
        when(listener.isReady()).thenReturn(true);
        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            adapter.streamSql(allocator, "SELECT range AS id FROM range(0, 5)", listener, true);
            assertEquals(1, adapter.cachedStatements());
        } finally {
            System.clearProperty("duckDbStatementCache");
            ioPool.shutdownNow();
        }
    }

    /** Verifies streaming reuses DuckDB batches without scheduling background buffering. */
    @Test
    void streamSqlDoesNotScheduleBatchBuffering() throws Exception {
        ExecutorService ioPool = mock(ExecutorService.class);
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        when(listener.isReady()).thenReturn(true);

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            adapter.streamSql(allocator,
                    "SELECT range AS id FROM range(0, 5)", listener, true);
        }

        verify(listener).start(any(VectorSchemaRoot.class));
        verify(listener, org.mockito.Mockito.times(3)).putNext();
        verifyNoInteractions(ioPool);
    }

    /** Verifies DuckDB produces rows as the Flight consumer takes them instead of materializing the result. */
    @Test
    void streamSqlDoesNotMaterializeTheResultBeforeTheFirstBatch() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 4096, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        CountDownLatch firstBatch = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(listener.isReady()).thenReturn(true);
        doAnswer(invocation -> {
            firstBatch.countDown();
            release.await(30, TimeUnit.SECONDS);
            return null;
        }).when(listener).putNext();
        long total = 20_000_000L;

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            try (Statement s = adapter.connection().createStatement()) {
                s.execute("CREATE SEQUENCE produced");
            }
            Future<Void> result = caller.submit(() -> {
                adapter.streamSql(allocator,
                        "SELECT nextval('produced') AS id FROM range(0, " + total + ")", listener, true);
                return null;
            });
            assertTrue(firstBatch.await(60, TimeUnit.SECONDS));
            long produced;
            try (Statement s = adapter.connection().createStatement();
                    java.sql.ResultSet rs = s.executeQuery(
                            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'produced'")) {
                assertTrue(rs.next());
                produced = rs.getLong(1);
            }
            release.countDown();
            result.get(60, TimeUnit.SECONDS);
            assertTrue(produced < total / 2,
                    "DuckDB had already produced " + produced + " of " + total + " rows when the first batch was sent");
        } finally {
            release.countDown();
            caller.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    /** Verifies a stream that ends early, by failure or by the client, leaves nothing behind in DuckDB's memory. */
    @Test
    void streamsThatEndEarlyReleaseTheirMemory() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 4096, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        String sql = "SELECT i % 3000000 AS k, count(*) AS c, sum(i) AS s FROM range(0, 12000000) t(i) GROUP BY 1";
        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            for (int round = 0; round < 6; round++) {
                FlightProducer.ServerStreamListener listener = mock(FlightProducer.ServerStreamListener.class);
                when(listener.isReady()).thenReturn(true);
                AtomicInteger batches = new AtomicInteger();
                doAnswer(invocation -> {
                    if (batches.incrementAndGet() == 3) {
                        throw new IllegalStateException("client went away");
                    }
                    return null;
                }).when(listener).putNext();
                Future<Void> result = caller.submit(() -> {
                    adapter.streamSql(allocator, sql, listener, true);
                    return null;
                });
                assertThrows(Exception.class, () -> result.get(120, TimeUnit.SECONDS));
            }
            long held;
            try (Statement s = adapter.connection().createStatement();
                    ResultSet rs = s.executeQuery("SELECT coalesce(sum(memory_usage_bytes), 0) FROM duckdb_memory()")) {
                assertTrue(rs.next());
                held = rs.getLong(1);
            }
            assertTrue(held < 64L * 1024 * 1024, "DuckDB still holds " + held + " bytes after the streams ended");
        } finally {
            caller.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    /** Verifies the cache properties switch DuckDB's file and metadata caches off. */
    @Test
    void cacheProperties() throws Exception {
        System.setProperty("duckDbExternalFileCache", "false");
        System.setProperty("duckDbObjectCache", "false");
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 4096, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        try (DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool);
                Statement s = adapter.connection().createStatement();
                java.sql.ResultSet rs = s.executeQuery("SELECT name, value FROM duckdb_settings() "
                        + "WHERE name IN ('enable_external_file_cache', 'enable_object_cache')")) {
            java.util.Map<String, String> values = new java.util.HashMap<>();
            while (rs.next()) {
                values.put(rs.getString(1), rs.getString(2));
            }
            assertEquals("false", values.get("enable_external_file_cache"));
            assertEquals("false", values.get("enable_object_cache"));
        } finally {
            System.clearProperty("duckDbExternalFileCache");
            System.clearProperty("duckDbObjectCache");
            ioPool.shutdownNow();
        }
    }

    /** Verifies the scan keeps a bounded read-ahead and is free to emit rows out of order. */
    @Test
    void connectionReadsAheadAndDoesNotPreserveInsertionOrder() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 4096, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        try (DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool);
                Statement s = adapter.connection().createStatement();
                java.sql.ResultSet rs = s.executeQuery("SELECT name, value FROM duckdb_settings() "
                        + "WHERE name IN ('preserve_insertion_order', 'streaming_buffer_size')")) {
            java.util.Map<String, String> values = new java.util.HashMap<>();
            while (rs.next()) {
                values.put(rs.getString(1), rs.getString(2));
            }
            assertEquals("false", values.get("preserve_insertion_order"));
            assertEquals("64.0 MiB", values.get("streaming_buffer_size"));
        } finally {
            ioPool.shutdownNow();
        }
    }

    /** Verifies a configured spill directory reaches DuckDB, so a big aggregate can leave memory. */
    @Test
    void spillDirectoryIsConfiguredWhenGiven() throws Exception {
        java.nio.file.Path spill = java.nio.file.Files.createTempDirectory("duckdb-spill");
        System.setProperty("duckDbTempDirectory", spill.toString());
        System.setProperty("duckDbMaxTempSize", "2GiB");
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 4096, 1, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        try (DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool);
                Statement s = adapter.connection().createStatement();
                java.sql.ResultSet rs = s.executeQuery("SELECT name, value FROM duckdb_settings() "
                        + "WHERE name IN ('temp_directory', 'max_temp_directory_size')")) {
            java.util.Map<String, String> values = new java.util.HashMap<>();
            while (rs.next()) {
                values.put(rs.getString(1), rs.getString(2));
            }
            assertEquals(spill.toString(), values.get("temp_directory"));
            assertEquals("2.0 GiB", values.get("max_temp_directory_size"));
        } finally {
            System.clearProperty("duckDbTempDirectory");
            System.clearProperty("duckDbMaxTempSize");
            ioPool.shutdownNow();
        }
    }

    /** Verifies stream completion is signalled immediately after the final batch. */
    @Test
    void streamSqlDoesNotAddPollingDelayAfterFinalBatch() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 1, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);
        CountDownLatch finalBatchSent = new CountDownLatch(3);
        when(listener.isReady()).thenReturn(true);
        doAnswer(invocation -> {
            finalBatchSent.countDown();
            return null;
        }).when(listener).putNext();

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            Future<Void> result = caller.submit(() -> {
                adapter.streamSql(allocator,
                        "SELECT range AS id FROM range(0, 5)", listener, true);
                return null;
            });
            assertTrue(finalBatchSent.await(1, TimeUnit.SECONDS));
            assertNull(result.get(75, TimeUnit.MILLISECONDS));
        } finally {
            caller.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    /** Verifies a stalled Flight consumer aborts the DuckDB producer with timeout status. */
    @Test
    void streamSqlPropagatesListenerTimeout() throws Exception {
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AppConfig config = new AppConfig(
                3, 2, 1, 131072, 1, 1, 1,
                null, false, null, null,
                null, null, null, false, 2_147_483_648L, 1048576, 67108864, 25L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        FlightProducer.ServerStreamListener listener =
                mock(FlightProducer.ServerStreamListener.class);

        try (RootAllocator allocator = new RootAllocator();
                DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool)) {
            FlightRuntimeException exception = assertTimeoutPreemptively(
                    Duration.ofSeconds(1), () -> assertThrows(FlightRuntimeException.class,
                            () -> adapter.streamSql(allocator,
                                    "SELECT range AS id FROM range(0, 5)",
                                    listener, true)));
            assertEquals(FlightStatusCode.TIMED_OUT, exception.status().code());
        } finally {
            ioPool.shutdownNow();
        }
    }

    // ── buildDuckSql / buildDuckSqlWithFilter ─────────────────────────────

    @Test
    void buildDuckSqlWithColumnSelect() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT id, name FROM s.t WHERE id > 0");
        String sql = DuckDbAdapter.buildDuckSql(pq, "my_from");
        assertTrue(sql.contains("SELECT \"id\", \"name\" FROM my_from"));
        assertTrue(sql.contains("\"id\" > 0"));
    }

    /** The filter forms the StarRocks frontend pushes beyond column-versus-constant must run unchanged in DuckDB. */
    @Test
    void pushedLikeColumnComparisonAndFunctionPredicatesFilterRows() throws Exception {
        ParquetQueryParser pq = ParquetQueryParser.parse("SELECT id FROM s.t WHERE ((a < b) AND "
                + "(substring(p, 1, 2) IN ('13', '31')) AND (t LIKE '%BRASS') AND (NOT (c LIKE '%x%y%')) "
                + "AND (year(d) = 1995))");
        String from = "(SELECT * FROM (VALUES "
                + "(1, 1, 2, '13-abc', 'SMALL BRASS', 'zz', DATE '1995-03-01'),"
                + "(2, 3, 2, '13-abc', 'SMALL BRASS', 'zz', DATE '1995-03-01'),"
                + "(3, 1, 2, '99-abc', 'SMALL BRASS', 'zz', DATE '1995-03-01'),"
                + "(4, 1, 2, '31-abc', 'SMALL COPPER', 'zz', DATE '1995-03-01'),"
                + "(5, 1, 2, '31-abc', 'LARGE BRASS', 'axxyb', DATE '1995-03-01'),"
                + "(6, 1, 2, '31-abc', 'LARGE BRASS', 'zz', DATE '1996-03-01'),"
                + "(7, NULL, 2, '31-abc', 'LARGE BRASS', 'zz', DATE '1995-03-01'),"
                + "(8, 1, 2, '31-abc', 'LARGE BRASS', 'zz', DATE '1995-12-31')"
                + ") AS v(id, a, b, p, t, c, d))";
        String sql = DuckDbAdapter.buildDuckSql(pq, from) + " ORDER BY \"id\"";
        java.util.List<Integer> ids = new java.util.ArrayList<>();
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = connection.createStatement();
                java.sql.ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                ids.add(rs.getInt(1));
            }
        }
        assertEquals(java.util.List.of(1, 8), ids, sql);
    }

    @Test
    void buildDuckSqlCastsDecimalSumToSparkPrecision() {
        // DuckDB widens decimal sums to precision 38; the pushed SUM must be cast
        // back to Decimal(min(38, p + 10), s) so the streamed batch type matches
        // the FlightInfo schema the strict columnar reader validates against.
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT sum(cast(l_quantity as decimal(15,2))) FROM s.t");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");
        assertTrue(sql.contains("as decimal(25,2))"),
                "SUM of decimal(15,2) must be cast to decimal(25,2). Got: " + sql);
        assertTrue(sql.matches(".*cast\\(sum\\(.*\\) as decimal\\(25,2\\)\\).*"),
                "Got: " + sql);
    }

    @Test
    void buildDuckSqlWithCountStar() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT count(*) FROM s.t");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");
        assertTrue(sql.contains("count(*)"));
        assertTrue(sql.contains("FROM t0"), "Got: " + sql);
    }

    @Test
    void buildDuckSqlWithGroupBy() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT bool_col, count(*) FROM s.t GROUP BY bool_col");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");
        assertTrue(sql.contains("GROUP BY \"bool_col\""), "Got: " + sql);
    }

    @Test
    void buildDuckSqlWithFilter() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT id FROM s.t WHERE id > 10");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");
        assertTrue(sql.contains("WHERE"), "Got: " + sql);
    }

    /** Verifies the TPC-H Q4 column comparison reaches DuckDB unchanged. */
    @Test
    void buildDuckSqlWithQ4ColumnComparison() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT l_orderkey FROM tpch.lineitem "
                        + "WHERE l_commitdate < l_receiptdate");

        String sql = DuckDbAdapter.buildDuckSql(pq, "lineitem_files");

        assertTrue(sql.contains("\"l_commitdate\" < \"l_receiptdate\""),
                "Got: " + sql);
    }

    @Test
    void buildDuckSqlWithFilterAppliedSkipsWhere() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT id FROM s.t WHERE id > 10");
        String sql = DuckDbAdapter.buildDuckSqlWithFilter(pq, "t0", true);
        assertFalse(sql.contains("WHERE"), "Got: " + sql);
    }

    @Test
    void buildDuckSqlWithSumMinMax() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT sum(amount), min(id), max(id) FROM s.t");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");
        assertTrue(sql.contains("sum(\"amount\")"), "Got: " + sql);
        assertTrue(sql.contains("min(\"id\")"), "Got: " + sql);
        assertTrue(sql.contains("max(\"id\")"), "Got: " + sql);
    }

    @Test
    void buildDuckSqlDoesNotQuoteDecimalSumAsOneIdentifier() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT sum(cast(l_extendedprice * (1 - l_discount) "
                        + "as decimal(32,4))) FROM tpch.lineitem");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");

        assertTrue(sql.contains("sum(cast("), "Got: " + sql);
        assertTrue(sql.contains("\"l_extendedprice\""), "Got: " + sql);
        assertTrue(sql.contains("\"l_discount\""), "Got: " + sql);
        assertFalse(sql.contains("sum(\"cast("), "Got: " + sql);
    }

    @Test
    void buildDuckSqlPreservesAggregateAliases() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT region, sum(revenue) AS total, count(*) AS rows "
                        + "FROM s.t GROUP BY region");

        String sql = DuckDbAdapter.buildDuckSql(pq, "read_parquet('part.parquet')");

        assertTrue(sql.contains("sum(\"revenue\") AS \"total\""), "Got: " + sql);
        assertTrue(sql.contains("count(*) AS \"rows\""), "Got: " + sql);
    }

    @Test
    void decimalSumExpressionExecutesInDuckDb() throws Exception {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT sum(cast(l_extendedprice * (1 - l_discount) "
                        + "as decimal(32,4))) FROM tpch.lineitem");
        String sql = DuckDbAdapter.buildDuckSql(pq, "q1_input");

        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE q1_input (l_extendedprice DECIMAL(15,2), "
                    + "l_discount DECIMAL(15,2))");
            statement.execute("INSERT INTO q1_input VALUES (100.00, 0.10)");
            try (ResultSet result = statement.executeQuery(sql)) {
                assertTrue(result.next());
                assertEquals(0, new java.math.BigDecimal("90.0000")
                        .compareTo(result.getBigDecimal(1)));
                assertEquals(38, result.getMetaData().getPrecision(1));
                assertEquals(4, result.getMetaData().getScale(1));
            }
        }
    }

    @Test
    void buildDuckSqlWithCountColumn() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT count(id) FROM s.t");
        String sql = DuckDbAdapter.buildDuckSql(pq, "t0");
        assertTrue(sql.contains("count(\"id\")"), "Got: " + sql);
    }

    // ── buildGroupedDuckSql ───────────────────────────────────────────────

    @Test
    void buildGroupedDuckSqlSingleFile() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT count(*) FROM s.t");
        String sql = DuckDbAdapter.buildGroupedDuckSql(pq, 1, false);
        assertTrue(sql.contains("FROM \"t0\""), "Got: " + sql);
        assertFalse(sql.contains("UNION ALL"), "Got: " + sql);
    }

    @Test
    void buildGroupedDuckSqlMultipleFiles() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT count(*) FROM s.t");
        String sql = DuckDbAdapter.buildGroupedDuckSql(pq, 3, false);
        assertTrue(sql.contains("UNION ALL"), "Got: " + sql);
        assertTrue(sql.contains("\"t0\""), "Got: " + sql);
        assertTrue(sql.contains("\"t1\""), "Got: " + sql);
        assertTrue(sql.contains("\"t2\""), "Got: " + sql);
        assertTrue(sql.startsWith("SELECT count(*) AS \"count(*)\" FROM ("), "Got: " + sql);
    }

    // ── buildSelectSql ────────────────────────────────────────────────────

    /** Checks the generated DuckDB plan uses Top-N after filtering with explicit sort semantics. */
    @Test
    void buildsLocalTopNSql() throws Exception {
        String query = "/*+ flight_local_topn */ SELECT id FROM test_schema.orders WHERE id > 0"
                + " ORDER BY total DESC NULLS FIRST, id ASC NULLS LAST LIMIT 2";
        String from = "(VALUES (0, NULL), (1, 50.00), (2, NULL), (3, 50.00), (4, 25.00)) AS t(id, total)";
        String sql = DuckDbAdapter.buildSelectSql(ParquetQueryParser.parse(query), from);
        assertTrue(sql.endsWith(" ORDER BY \"total\" DESC NULLS FIRST, \"id\" ASC NULLS LAST LIMIT 2"), sql);
        try (var connection = java.sql.DriverManager.getConnection("jdbc:duckdb:");
                var statement = connection.createStatement()) {
            try (var plan = statement.executeQuery("EXPLAIN " + sql)) {
                assertTrue(plan.next());
                assertTrue(plan.getString(2).contains("TOP_N"), plan.getString(2));
            }
            try (var rows = statement.executeQuery(sql)) {
                assertTrue(rows.next());
                assertEquals(2, rows.getInt(1));
                assertTrue(rows.next());
                assertEquals(1, rows.getInt(1));
                assertFalse(rows.next());
            }
        }
        String ordinaryQuery = query.replace("flight_local_topn", "unrecognized_hint");
        assertFalse(DuckDbAdapter.buildSelectSql(ParquetQueryParser.parse(ordinaryQuery), from).contains(" LIMIT "));
        assertThrows(RuntimeException.class, () -> ParquetQueryParser.parse(query + " OFFSET 1"));
    }

    @Test
    void buildSelectSqlSelectStar() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT * FROM s.t");
        String sql = DuckDbAdapter.buildSelectSql(pq,
                DuckDbAdapter.readParquetFromClause(List.of("/data/f.parquet")));
        assertTrue(sql.contains("SELECT *"), "Got: " + sql);
        assertTrue(sql.contains("read_parquet"), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithColumns() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT id, name FROM s.t");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("\"id\", \"name\""), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithFilter() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT * FROM s.t WHERE id = 1");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("WHERE"), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithAggregation() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT count(*) FROM s.t WHERE id > 0");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("count(*)"), "Got: " + sql);
        assertTrue(sql.contains("WHERE"), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithCountColumn() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT count(id) FROM s.t");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("count(\"id\")"), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithSum() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT sum(amount) FROM s.t");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("sum(\"amount\")"), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithMin() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT min(id) FROM s.t");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("min(\"id\")"), "Got: " + sql);
    }

    @Test
    void buildSelectSqlWithMax() {
        ParquetQueryParser pq = ParquetQueryParser.parse(
                "SELECT max(id) FROM s.t");
        String sql = DuckDbAdapter.buildSelectSql(pq, "t0");
        assertTrue(sql.contains("max(\"id\")"), "Got: " + sql);
    }

    // ── appendSelectExpr ──────────────────────────────────────────────────

    @Test
    void appendSelectExprCountStar() {
        StringBuilder sb = new StringBuilder();
        ParquetQueryParser.SelectExpr expr = parseSingleExpr("SELECT count(*) FROM s.t");
        DuckDbAdapter.appendSelectExpr(sb, expr);
        assertTrue(sb.toString().startsWith("count(*)"),
                "Got: " + sb);
    }

    @Test
    void appendSelectExprCountColumn() {
        StringBuilder sb = new StringBuilder();
        ParquetQueryParser.SelectExpr expr = parseSingleExpr("SELECT count(id) FROM s.t");
        DuckDbAdapter.appendSelectExpr(sb, expr);
        assertTrue(sb.toString().contains("count(\"id\")"), "Got: " + sb);
    }

    @Test
    void appendSelectExprSum() {
        StringBuilder sb = new StringBuilder();
        ParquetQueryParser.SelectExpr expr = parseSingleExpr("SELECT sum(amount) FROM s.t");
        DuckDbAdapter.appendSelectExpr(sb, expr);
        assertTrue(sb.toString().contains("sum(\"amount\")"), "Got: " + sb);
    }

    @Test
    void appendSelectExprMin() {
        StringBuilder sb = new StringBuilder();
        ParquetQueryParser.SelectExpr expr = parseSingleExpr("SELECT min(price) FROM s.t");
        DuckDbAdapter.appendSelectExpr(sb, expr);
        assertTrue(sb.toString().contains("min(\"price\")"), "Got: " + sb);
    }

    @Test
    void appendSelectExprMax() {
        StringBuilder sb = new StringBuilder();
        ParquetQueryParser.SelectExpr expr = parseSingleExpr("SELECT max(score) FROM s.t");
        DuckDbAdapter.appendSelectExpr(sb, expr);
        assertTrue(sb.toString().contains("max(\"score\")"), "Got: " + sb);
    }

    @Test
    void appendSelectExprColumn() {
        StringBuilder sb = new StringBuilder();
        ParquetQueryParser.SelectExpr expr = parseSingleExpr("SELECT col_name FROM s.t");
        DuckDbAdapter.appendSelectExpr(sb, expr);
        assertTrue(sb.toString().contains("\"col_name\""), "Got: " + sb);
    }

    private static ParquetQueryParser.SelectExpr parseSingleExpr(String sql) {
        return ParquetQueryParser.parse(sql).selectExprs.get(0);
    }

    private static org.apache.hadoop.fs.Path writeStatsParquet(java.nio.file.Path dir) throws Exception {
        java.nio.file.Path file = dir.resolve("t.parquet");
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = connection.createStatement()) {
            statement.execute("COPY (SELECT i::BIGINT AS id, (i * 1.25)::DECIMAL(15,2) AS price, "
                    + "DATE '2020-01-01' + i::INTEGER AS day, 'v' || i AS name FROM range(1, 6) t(i)) "
                    + "TO '" + file + "' (FORMAT PARQUET)");
        }
        return new org.apache.hadoop.fs.Path(file.toUri());
    }

    private static java.util.Optional<Object[]> footerStatsOf(String sql, java.nio.file.Path dir) throws Exception {
        org.apache.hadoop.fs.FileSystem fs = org.apache.hadoop.fs.FileSystem
                .getLocal(new org.apache.hadoop.conf.Configuration()).getRaw();
        return DuckDbAdapter.footerStats(fs, writeStatsParquet(dir), ParquetQueryParser.parse(sql));
    }

    /** Raw physical statistics of a DECIMAL column are unscaled, so the fast path must hand over to DuckDB. */
    @Test
    void footerStatsDeclinesDecimalMinMax(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        assertTrue(footerStatsOf("SELECT MIN(price) AS a0, MAX(price) AS a1 FROM s.t", dir).isEmpty());
    }

    /** DATE statistics are day numbers and string statistics are binary, neither is an Arrow-ready value. */
    @Test
    void footerStatsDeclinesDateAndStringMinMax(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        assertTrue(footerStatsOf("SELECT MIN(day) AS a0 FROM s.t", dir).isEmpty());
        assertTrue(footerStatsOf("SELECT MAX(name) AS a0 FROM s.t", dir).isEmpty());
    }

    /** Plain integer columns keep the cheap footer path. */
    @Test
    void footerStatsKeepsIntegerMinMax(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        Object[] row = footerStatsOf("SELECT MIN(id) AS a0, MAX(id) AS a1 FROM s.t", dir).orElseThrow();
        assertEquals(1L, ((Number) row[0]).longValue());
        assertEquals(5L, ((Number) row[1]).longValue());
    }

    /** One database per server: its memory limit and threads must be shared by every worker's connection. */
    @Test
    void connectionsOfDifferentThreadsShareOneDatabase() throws Exception {
        ExecutorService ioPool = Executors.newFixedThreadPool(2);
        AppConfig config = new AppConfig(
                3, 4096, 2, 131072, 0, 1, 1,
                null, false, null, null,
                null, null, "1GB", false, 2_147_483_648L, 1048576, 67108864, 60000L, null, null,
                32010, 5701, 60, 3, 1000, 30000);
        try {
            DuckDbAdapter adapter = new DuckDbAdapter(config, ioPool);
            Future<?> create = ioPool.submit(() -> {
                try (Statement statement = adapter.connection().createStatement()) {
                    statement.execute("CREATE TABLE shared_probe AS SELECT 42 AS answer");
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            create.get(30, TimeUnit.SECONDS);
            Future<Integer> read = ioPool.submit(() -> {
                try (Statement statement = adapter.connection().createStatement();
                        ResultSet rs = statement.executeQuery("SELECT answer FROM shared_probe")) {
                    rs.next();
                    return rs.getInt(1);
                }
            });
            assertEquals(42, read.get(30, TimeUnit.SECONDS));
        } finally {
            ioPool.shutdownNow();
        }
    }
}
