package pro.surpin.data.arrowflight.trino.metadata;

import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import pro.surpin.data.arrowflight.trino.client.FlightTableStatistics;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.regex.Pattern;

/** Converts Flight estimates to the Trino statistics contract. */
final class FlightStatistics {
    private static final Pattern SERVER_COLUMN = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final double MAX_EXACT_INTEGER_BOUND = 0x1.fffffffffffffp52;

    /** Prevents construction. */
    private FlightStatistics() {
    }

    /**
     * Checks whether a column can be requested from the server.
     *
     * @param column candidate column
     * @return whether the server accepts the physical column name
     */
    static boolean supportsColumn(FlightColumnHandle column) {
        return column.expression() == null && SERVER_COLUMN.matcher(column.remoteName()).matches();
    }

    /**
     * Maps estimates to the requested Trino column handles.
     *
     * @param statistics server statistics
     * @param columns requested column handles
     * @return Trino statistics
     */
    static TableStatistics toTrino(FlightTableStatistics statistics, List<FlightColumnHandle> columns) {
        TableStatistics.Builder result = TableStatistics.builder().setRowCount(estimate(statistics.rows()));
        for (FlightColumnHandle column : columns) {
            var source = statistics.columns().get(column.remoteName());
            if (source != null) {
                ColumnStatistics values = ColumnStatistics.builder()
                        .setDistinctValuesCount(estimate(source.ndv()))
                        .setNullsFraction(nullFraction(statistics.rows(), source.nulls()))
                        .setDataSize(estimate(source.bytes()))
                        .setRange(range(column.type(), source))
                        .build();
                result.setColumnStatistics(column, values);
            }
        }
        return result.build();
    }

    /**
     * Converts a count to an estimate.
     *
     * @param count optional count
     * @return Trino estimate
     */
    private static Estimate estimate(OptionalLong count) {
        return count.isPresent() ? Estimate.of(count.getAsLong()) : Estimate.unknown();
    }

    /**
     * Computes a null fraction when the counts support it.
     *
     * @param rows table row count
     * @param nulls column null count
     * @return null fraction estimate
     */
    private static Estimate nullFraction(OptionalLong rows, OptionalLong nulls) {
        if (rows.isEmpty() || nulls.isEmpty() || rows.getAsLong() == 0 || nulls.getAsLong() > rows.getAsLong()) {
            return Estimate.unknown();
        }
        return Estimate.of((double) nulls.getAsLong() / rows.getAsLong());
    }

    /**
     * Converts bounds with compatible numeric semantics.
     *
     * @param type Trino column type
     * @param statistics server column statistics
     * @return compatible range when known
     */
    private static Optional<DoubleRange> range(Type type, FlightTableStatistics.ColumnStatistics statistics) {
        if (statistics.min().isEmpty() || statistics.max().isEmpty()) {
            return Optional.empty();
        }
        double min = statistics.min().getAsDouble();
        double max = statistics.max().getAsDouble();
        if (type instanceof DoubleType
                || (type instanceof RealType && min >= -Float.MAX_VALUE && max <= Float.MAX_VALUE)) {
            return Optional.of(new DoubleRange(min, max));
        }
        if (type instanceof BigintType || type instanceof IntegerType
                || type instanceof SmallintType || type instanceof TinyintType) {
            double low = -MAX_EXACT_INTEGER_BOUND;
            double high = MAX_EXACT_INTEGER_BOUND;
            if (type instanceof IntegerType) {
                low = Integer.MIN_VALUE;
                high = Integer.MAX_VALUE;
            } else if (type instanceof SmallintType) {
                low = Short.MIN_VALUE;
                high = Short.MAX_VALUE;
            } else if (type instanceof TinyintType) {
                low = Byte.MIN_VALUE;
                high = Byte.MAX_VALUE;
            }
            if (min >= low && max <= high && min == Math.rint(min) && max == Math.rint(max)) {
                return Optional.of(new DoubleRange(min, max));
            }
        }
        return Optional.empty();
    }
}
