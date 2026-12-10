package pro.surpin.data.arrowflight.trino.read;

import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.type.StandardTypes;
import org.apache.arrow.vector.VectorSchemaRoot;
import pro.surpin.data.arrowflight.trino.client.FlightService;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Adds bounded late filters to the outer Flight ticket just before the first read. */
final class FlightRuntimeFilters {
    private static final int ARF1 = 0x41524631;
    private static final int ARF2 = 0x41524632;
    private static final int MAX_FILTERS = 16;
    private static final int MAX_IN_KEYS = 4096;
    private static final int MAX_BLOOM_KEYS = 65_536;
    private static final int MAX_COLUMN_BYTES = 256;
    private static final int TICKET_TAG = (15 << 3) | 2;
    private static final int BUCKET_BYTES = 32;
    private static final int MAX_WITNESSES = 16;
    private static final int[] SALT = {0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
        0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31};
    private static final long MIX = 0xde5fb9d2630458e9L;
    private static final Set<String> INTEGRAL_TYPES = Set.of(
            StandardTypes.TINYINT, StandardTypes.SMALLINT, StandardTypes.INTEGER, StandardTypes.BIGINT);

    /** Prevents utility construction. */
    private FlightRuntimeFilters() { }

    /**
     * Reads the worker's latest filter on the first batch request.
     *
     * @param service Flight transport
     * @param split scan endpoint
     * @param columns physical output columns of the scan
     * @param filter native Trino filter
     * @param useIn whether to send small exact sets
     * @param useBloom whether to send larger exact sets as Bloom directories
     * @return lazy batch reader
     */
    static FlightService.BatchReader open(FlightService service, FlightSplit split, List<FlightColumnHandle> columns,
                                          DynamicFilter filter, boolean useIn, boolean useBloom) {
        return new FlightService.BatchReader() {
            private FlightService.BatchReader reader;
            private boolean closed;

            @Override
            public boolean next() throws IOException {
                if (closed) {
                    return false;
                }
                if (reader == null) {
                    if (filter.isComplete() && filter.getCurrentPredicate().isNone()) {
                        close();
                        return false;
                    }
                    reader = service.read(filteredSplit(split, columns, filter, useIn, useBloom));
                }
                return reader.next();
            }

            @Override
            public VectorSchemaRoot root() {
                return reader.root();
            }

            @Override
            public void close() {
                if (!closed) {
                    closed = true;
                    if (reader != null) {
                        reader.close();
                    }
                }
            }
        };
    }

    /**
     * Encodes complete discrete key sets on physical output columns.
     *
     * @param split original server endpoint
     * @param columns output columns
     * @param filter native Trino filter
     * @param useIn whether to send exact IN
     * @param useBloom whether to build a compatible Bloom directory
     * @return the split with its original or annotated ticket
     */
    static FlightSplit filteredSplit(FlightSplit split, List<FlightColumnHandle> columns,
                                     DynamicFilter filter, boolean useIn, boolean useBloom) {
        if (!filter.isComplete()) {
            return split;
        }
        var domains = filter.getCurrentPredicate().getDomains().orElseGet(java.util.Map::of);
        List<KeySet> in = new ArrayList<>();
        List<Bloom> blooms = new ArrayList<>();
        for (FlightColumnHandle column : columns.stream().distinct().toList()) {
            if (in.size() + blooms.size() >= MAX_FILTERS) {
                break;
            }
            Domain domain = domains.get(column);
            if (domain == null || domain.isNullAllowed() || column.expression() != null
                    || !column.type().equals(domain.getType())
                    || !INTEGRAL_TYPES.contains(column.type().getTypeSignature().getBase())) {
                continue;
            }
            byte[] name = column.remoteName().getBytes(StandardCharsets.UTF_8);
            var ranges = domain.getValues().getRanges();
            int count = ranges.getRangeCount();
            if (name.length == 0 || name.length > MAX_COLUMN_BYTES || count == 0
                    || count > (useBloom ? MAX_BLOOM_KEYS : MAX_IN_KEYS)) {
                continue;
            }
            List<Range> keys = ranges.getOrderedRanges();
            if (!keys.stream().allMatch(Range::isSingleValue)) {
                continue;
            }
            long[] values = keys.stream().mapToLong(range -> (long) range.getSingleValue()).toArray();
            if (useIn && count <= MAX_IN_KEYS) {
                in.add(new KeySet(name, values));
            } else if (useBloom && count > MAX_IN_KEYS) {
                blooms.add(buildBloom(name, values));
            }
        }
        if (in.isEmpty() && blooms.isEmpty()) {
            return split;
        }
        return new FlightSplit(split.uris(), append(split.ticket(), encode(in, blooms)));
    }

    /**
     * Builds the same single-partition split-block directory as Spark.
     *
     * @param name UTF-8 bytes of the output column
     * @param keys complete non-null key set
     * @return directory and known positive witnesses
     */
    private static Bloom buildBloom(byte[] name, long[] keys) {
        int wanted = Math.max(2, (keys.length * 12 + 255) / 256);
        int logBuckets = Integer.SIZE - Integer.numberOfLeadingZeros(wanted - 1);
        ByteBuffer directory = ByteBuffer.allocate(BUCKET_BYTES << logBuckets).order(ByteOrder.LITTLE_ENDIAN);
        for (long key : keys) {
            long hash = Math.unsignedMultiplyHigh(key, MIX) + key * MIX;
            int bucket = (int) (hash & ((1L << logBuckets) - 1)) * BUCKET_BYTES;
            int mask = (int) (hash >>> logBuckets);
            for (int i = 0; i < SALT.length; i++) {
                int offset = bucket + i * Integer.BYTES;
                directory.putInt(offset, directory.getInt(offset) | (1 << ((mask * SALT[i]) >>> 27)));
            }
        }
        long[] witnesses = new long[Math.min(MAX_WITNESSES, keys.length)];
        for (int i = 0; i < witnesses.length; i++) {
            witnesses[i] = keys[i * keys.length / witnesses.length];
        }
        return new Bloom(name, logBuckets, directory.array(), witnesses);
    }

    /**
     * Serializes exact filters and optional Bloom directories to the server's runtime format.
     *
     * @param in exact key sets
     * @param blooms compatible directories
     * @return ARF1 or ARF2 payload
     */
    private static byte[] encode(List<KeySet> in, List<Bloom> blooms) {
        int size = 8 + in.stream().mapToInt(key -> 8 + key.name().length + 8 * key.values().length).sum();
        if (!blooms.isEmpty()) {
            size += 4 + blooms.stream()
                    .mapToInt(bloom -> 24 + bloom.name().length + bloom.directory().length + 9 * bloom.witnesses().length).sum();
        }
        ByteBuffer block = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        block.putInt(blooms.isEmpty() ? ARF1 : ARF2).putInt(in.size());
        for (KeySet key : in) {
            block.putInt(key.name().length).put(key.name()).putInt(key.values().length);
            for (long value : key.values()) {
                block.putLong(value);
            }
        }
        if (!blooms.isEmpty()) {
            block.putInt(blooms.size());
            for (Bloom bloom : blooms) {
                block.putInt(bloom.name().length).put(bloom.name()).putInt(1)
                        .putInt(bloom.logBuckets()).putLong(bloom.directory().length).put(bloom.directory())
                        .putInt(bloom.witnesses().length);
                for (long witness : bloom.witnesses()) {
                    block.putLong(witness).put((byte) 1);
                }
            }
        }
        return block.array();
    }

    /**
     * Appends an outer Protobuf field without changing any original ticket bytes.
     *
     * @param ticket server ticket
     * @param block runtime filter payload
     * @return ticket carrying field 15
     */
    private static byte[] append(byte[] ticket, byte[] block) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(ticket.length + block.length + 6);
        out.writeBytes(ticket);
        out.write(TICKET_TAG);
        int length = block.length;
        while (length > 0x7f) {
            out.write((length & 0x7f) | 0x80);
            length >>>= 7;
        }
        out.write(length);
        out.writeBytes(block);
        return out.toByteArray();
    }

    /** A bounded exact key set for one physical output column. */
    private record KeySet(byte[] name, long[] values) { }

    /** One split-block directory and its positive witnesses. */
    private record Bloom(byte[] name, int logBuckets, byte[] directory, long[] witnesses) { }
}
