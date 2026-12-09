package pro.surpin.data.arrowflight.server.adapters.paimon;

import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.utils.CloseableIterator;
import pro.surpin.data.arrowflight.server.model.HandleState.PaimonRead;

import java.io.IOException;
import java.util.List;
import java.util.function.BooleanSupplier;

/** Streams Paimon rows into bounded Arrow batches for DuckDB. */
final class PaimonArrowReader extends ArrowReader {
    private final HdfsPaimonTableProvider provider;
    private final PaimonRead scan;
    private final int batchSize;
    private final BooleanSupplier cancelled;
    private CloseableIterator<InternalRow> rows;

    /**
     * Creates a lazy reader for the planned snapshot.
     *
     * @param allocator Arrow allocator
     * @param provider HDFS table provider
     * @param scan pinned scan details
     * @param batchSize maximum rows in an Arrow batch
     * @param cancelled client cancellation check
     */
    PaimonArrowReader(BufferAllocator allocator, HdfsPaimonTableProvider provider, PaimonRead scan,
            int batchSize, BooleanSupplier cancelled) {
        super(allocator);
        this.provider = provider;
        this.scan = scan;
        this.batchSize = batchSize;
        this.cancelled = cancelled;
    }

    @Override
    protected Schema readSchema() throws IOException {
        return Schema.fromJSON(scan.schemaJson());
    }

    @Override
    public boolean loadNextBatch() throws IOException {
        checkCancelled();
        if (scan.tableUri() == null) {
            return false;
        }
        if (rows == null) {
            ReadBuilder read = provider.openSnapshot(scan.tableUri(), scan.snapshotId()).newReadBuilder();
            rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator();
        }
        if (!rows.hasNext()) {
            return false;
        }
        prepareLoadNextBatch();
        VectorSchemaRoot root = getVectorSchemaRoot();
        root.allocateNew();
        List<FieldVector> columns = root.getFieldVectors();
        int count = 0;
        do {
            checkCancelled();
            PaimonArrowValues.writeRow(columns, count++, rows.next());
        } while (count < batchSize && rows.hasNext());
        root.setRowCount(count);
        return true;
    }

    /** Checks whether the client has cancelled the scan. */
    private void checkCancelled() {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw CallStatus.CANCELLED.withDescription("Paimon scan cancelled").toRuntimeException();
        }
    }

    @Override
    protected void closeReadSource() throws IOException {
        if (rows != null) {
            try {
                rows.close();
            } catch (Exception e) {
                throw new IOException("Unable to close Paimon reader", e);
            }
        }
    }

    @Override
    public long bytesRead() {
        return 0L;
    }
}
