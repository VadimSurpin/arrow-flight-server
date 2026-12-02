package pro.surpin.data.arrowflight.trino.client;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.OptionalLong;

/**
 * Represents table statistics returned by Flight.
 *
 * @param rows row count when known
 * @param columns statistics by column name
 */
public record FlightTableStatistics(OptionalLong rows, Map<String, ColumnStatistics> columns) {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /**
     * Represents statistics of one column.
     *
     * @param min approximate lower bound when known
     * @param max approximate upper bound when known
     * @param nulls null count when known
     * @param bytes uncompressed size when known
     * @param ndv distinct count estimate when available
     * @param separableGroups server-reported group count when known
     */
    public record ColumnStatistics(OptionalDouble min, OptionalDouble max, OptionalLong nulls,
            OptionalLong bytes, OptionalLong ndv, OptionalLong separableGroups) { }

    /**
     * Creates statistics with an immutable column map.
     *
     * @param rows row count when known
     * @param columns statistics by column name
     */
    public FlightTableStatistics {
        columns = Map.copyOf(columns);
    }

    /**
     * Parses a Flight statistics response.
     *
     * @param body response bytes
     * @return table statistics
     * @throws IOException if the response is invalid
     */
    public static FlightTableStatistics parse(byte[] body) throws IOException {
        JsonNode table = JSON.readTree(body);
        if (table == null || !table.isObject()) {
            throw new IOException("Expected a table statistics object");
        }
        JsonNode columnMap = table.path("columns");
        Map<String, ColumnStatistics> columns = new HashMap<>();
        if (!columnMap.isMissingNode() && !columnMap.isNull()) {
            if (!columnMap.isObject()) {
                throw new IOException("Expected a column statistics map");
            }
            var entries = columnMap.fields();
            while (entries.hasNext()) {
                var entry = entries.next();
                columns.put(entry.getKey(), parseColumn(entry.getValue()));
            }
        }
        return new FlightTableStatistics(count(table, "rows", -1), columns);
    }

    /**
     * Parses statistics for one column.
     *
     * @param column column statistics object
     * @return column statistics
     * @throws IOException if column statistics are invalid
     */
    private static ColumnStatistics parseColumn(JsonNode column) throws IOException {
        if (!column.isObject()) {
            throw new IOException("Expected a column statistics object");
        }
        OptionalDouble min = bound(column, "min");
        OptionalDouble max = bound(column, "max");
        if (min.isPresent() && max.isPresent() && min.getAsDouble() > max.getAsDouble()) {
            throw new IOException("Minimum exceeds maximum");
        }
        return new ColumnStatistics(min, max, count(column, "nulls", -1), count(column, "bytes", -1),
                count(column, "ndv", -1), count(column, "separableGroups", 0));
    }

    /**
     * Reads a count with an explicit unknown marker.
     *
     * @param object statistics object
     * @param field field name
     * @param unknown wire value for unknown
     * @return count when known
     * @throws IOException if the count is invalid
     */
    private static OptionalLong count(JsonNode object, String field, long unknown) throws IOException {
        JsonNode value = object.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return OptionalLong.empty();
        }
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IOException("Invalid statistics count: " + field);
        }
        long count = value.longValue();
        if (count == unknown) {
            return OptionalLong.empty();
        }
        if (count < 0) {
            throw new IOException("Invalid statistics count: " + field);
        }
        return OptionalLong.of(count);
    }

    /**
     * Reads an approximate numeric bound.
     *
     * @param object statistics object
     * @param field field name
     * @return approximate bound when known
     * @throws IOException if the bound is invalid
     */
    private static OptionalDouble bound(JsonNode object, String field) throws IOException {
        JsonNode value = object.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return OptionalDouble.empty();
        }
        if (!value.isNumber() || !Double.isFinite(value.doubleValue())) {
            throw new IOException("Invalid statistics bound: " + field);
        }
        return OptionalDouble.of(value.doubleValue());
    }
}
