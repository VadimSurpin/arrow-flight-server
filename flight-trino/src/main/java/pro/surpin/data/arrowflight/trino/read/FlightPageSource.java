package pro.surpin.data.arrowflight.trino.read;

import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;
import pro.surpin.data.arrowflight.trino.metadata.AggregateSpec;
import pro.surpin.data.arrowflight.trino.type.ArrowToTrinoBlockConverter;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorPageSource;

import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.OptionalLong;

/** Streams Arrow batches of one Flight endpoint as Trino pages. */
final class FlightPageSource implements ConnectorPageSource {
    private final FlightService.BatchReader reader;
    private final List<FlightColumnHandle> columns;
    private final List<AggregateSpec> aggregates;
    private final boolean complete;

    private boolean finished;
    private long remainingRows;
    private long completedBytes;
    private long completedPositions;
    private long readTimeNanos;
    private long memoryUsage;

    /**
     * Creates a page source.
     *
     * @param reader endpoint reader
     * @param columns output columns, possibly empty for row counting
     */
    FlightPageSource(FlightService.BatchReader reader, List<FlightColumnHandle> columns) {
        this(reader, columns, List.of());
    }

    /**
     * Creates a page source with native aggregate state assembly.
     *
     * @param reader endpoint reader
     * @param columns output columns
     * @param aggregates partial aggregate contracts
     */
    FlightPageSource(FlightService.BatchReader reader, List<FlightColumnHandle> columns, List<AggregateSpec> aggregates) {
        this(reader, columns, aggregates, false, Long.MAX_VALUE);
    }

    /**
     * Creates a page source with aggregate decoding.
     *
     * @param reader endpoint reader
     * @param columns output columns
     * @param aggregates aggregate contracts
     * @param complete whether this endpoint owns whole groups and returns inputs to final scalar values
     * @param rowLimit maximum number of rows to return from this endpoint
     */
    FlightPageSource(FlightService.BatchReader reader, List<FlightColumnHandle> columns, List<AggregateSpec> aggregates,
                     boolean complete, long rowLimit) {
        this.reader = reader;
        this.complete = complete;
        this.remainingRows = rowLimit;
        this.columns = List.copyOf(columns);
        this.aggregates = List.copyOf(aggregates);
    }

    @Override
    public long getCompletedBytes() {
        return completedBytes;
    }

    @Override
    public OptionalLong getCompletedPositions() {
        return OptionalLong.of(completedPositions);
    }

    @Override
    public long getReadTimeNanos() {
        return readTimeNanos;
    }

    @Override
    public boolean isFinished() {
        return finished;
    }

    @Override
    public Page getNextPage() {
        if (finished) {
            return null;
        }
        long start = System.nanoTime();
        try {
            if (remainingRows == 0 || !reader.next()) {
                close();
                return null;
            }
            VectorSchemaRoot root = reader.root();
            Map<String, Block> states = new LinkedHashMap<>();
            for (AggregateSpec aggregate : aggregates) {
                states.put(aggregate.output().remoteName(), complete
                        ? FlightAggregationStates.readFinal(aggregate, root) : FlightAggregationStates.read(aggregate, root));
            }
            memoryUsage = root.getFieldVectors().stream()
                    .mapToLong(FlightPageSource::retainedBytes).sum();
            int rows = (int) Math.min(root.getRowCount(), remainingRows);
            Block[] blocks = new Block[columns.size()];
            for (int i = 0; i < blocks.length; i++) {
                FlightColumnHandle column = columns.get(i);
                if (states.containsKey(column.remoteName())) {
                    blocks[i] = states.get(column.remoteName());
                    continue;
                }
                FieldVector vector = root.getVector(column.remoteName());
                if (vector == null) {
                    throw new IllegalStateException("Flight stream has no column " + column.remoteName());
                }
                blocks[i] = ArrowToTrinoBlockConverter.toBlock(column.type(), vector, rows);
            }
            completedPositions += root.getRowCount();
            remainingRows -= rows;
            for (FieldVector vector : root.getFieldVectors()) {
                completedBytes += vector.getBufferSize();
            }
            Page page = new Page(rows, blocks);
            if (remainingRows == 0) {
                close();
            }
            return page;
        } catch (IOException e) {
            closeAfterFailure(e);
            throw new UncheckedIOException(e);
        } catch (RuntimeException e) {
            closeAfterFailure(e);
            throw e;
        } finally {
            readTimeNanos += System.nanoTime() - start;
        }
    }

    @Override
    public long getMemoryUsage() {
        return memoryUsage;
    }

    /**
     * Closes the reader while preserving the original read or conversion failure.
     *
     * @param failure original failure
     */
    private void closeAfterFailure(Exception failure) {
        try {
            close();
        } catch (RuntimeException closeFailure) {
            if (closeFailure != failure) {
                failure.addSuppressed(closeFailure);
            }
        }
    }

    /**
     * Counts retained buffers including nested values.
     * @param vector Arrow vector
     * @return retained bytes
     */
    private static long retainedBytes(FieldVector vector) {
        return vector.getFieldBuffers().stream().mapToLong(buffer -> buffer.capacity()).sum()
                + vector.getChildrenFromFields().stream().mapToLong(FlightPageSource::retainedBytes).sum();
    }

    @Override
    public void close() {
        if (!finished) {
            finished = true;
            memoryUsage = 0;
            reader.close();
        }
    }
}
