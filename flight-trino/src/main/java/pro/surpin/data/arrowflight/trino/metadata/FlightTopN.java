package pro.surpin.data.arrowflight.trino.metadata;

import io.trino.spi.connector.SortOrder;

import java.util.List;

/**
 * Top-N evaluated independently at each Flight endpoint.
 *
 * @param limit maximum rows per endpoint
 * @param keys physical sort columns in comparison order
 */
public record FlightTopN(long limit, List<Key> keys) {
    /**
     * Copies the ordered list for use in a distributed table handle.
     *
     * @param limit maximum rows per endpoint
     * @param keys physical sort columns
     */
    public FlightTopN {
        keys = List.copyOf(keys);
    }

    /**
     * A physical column and its Trino sort order.
     *
     * @param column physical column name
     * @param order direction and null placement
     */
    public record Key(String column, SortOrder order) { }
}
