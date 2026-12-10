package pro.surpin.data.arrowflight.trino.read;

import pro.surpin.data.arrowflight.trino.metadata.AggregateSpec;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;

import io.trino.spi.type.RowType;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks native state assembly, empty defaults and malformed remote results. */
@Tag("unit")
class FlightAggregationStatesTest {
    private static final FlightColumnHandle LONG_INPUT = new FlightColumnHandle("v", "v", BIGINT);
    private static final FlightColumnHandle DOUBLE_INPUT = new FlightColumnHandle("d", "d", DOUBLE);
    private static final RowType AVERAGE_TYPE = RowType.anonymous(List.of(DOUBLE, BIGINT));

    /** Checks empty states preserve COUNT zero and SQL NULL for other final results. */
    @Test
    void buildsEmptyNativeStates() {
        for (AggregateSpec.Function function : AggregateSpec.Function.values()) {
            var specification = specification(function);
            var block = FlightAggregationStates.empty(specification);
            assertEquals(1, block.getPositionCount());
            switch (function) {
                case COUNT -> assertEquals(0L, BIGINT.getLong(block, 0));
                case AVG -> {
                    var row = AVERAGE_TYPE.getObject(block, 0);
                    assertFalse(block.isNull(0));
                    assertEquals(0.0, DOUBLE.getDouble(row.getRawFieldBlock(0), row.getRawIndex()));
                    assertEquals(0L, BIGINT.getLong(row.getRawFieldBlock(1), row.getRawIndex()));
                }
                default -> assertTrue(block.isNull(0));
            }
        }
    }

    /** Checks AVG uses sum/count states and normalizes empty sums to zero. */
    @Test
    void assemblesAverageStates() {
        var specification = specification(AggregateSpec.Function.AVG);
        try (var allocator = new RootAllocator();
             var sums = new Float8Vector("state_sum", allocator);
             var counts = new BigIntVector("state_count", allocator)) {
            sums.allocateNew(2);
            counts.allocateNew(2);
            sums.set(0, 30.0);
            sums.setNull(1);
            counts.set(0, 2L);
            counts.set(1, 0L);
            sums.setValueCount(2);
            counts.setValueCount(2);
            try (var root = VectorSchemaRoot.of(sums, counts)) {
                root.setRowCount(2);
                var block = FlightAggregationStates.read(specification, root);
                var row = AVERAGE_TYPE.getObject(block, 0);
                assertEquals(30.0, DOUBLE.getDouble(row.getRawFieldBlock(0), row.getRawIndex()));
                assertEquals(2L, BIGINT.getLong(row.getRawFieldBlock(1), row.getRawIndex()));
                var empty = AVERAGE_TYPE.getObject(block, 1);
                assertEquals(0.0, DOUBLE.getDouble(empty.getRawFieldBlock(0), empty.getRawIndex()));
                counts.set(1, 1L);
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(specification, root));
                counts.set(1, -1L);
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(specification, root));
                counts.setNull(1);
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(specification, root));
                counts.set(1, 0L);
                sums.set(1, 10.0);
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(specification, root));
            }
        }
    }

    /** Checks full AVG yields scalar results, including NULL, NaN and infinity. */
    @Test
    void finishesCompleteAverages() {
        try (var allocator = new RootAllocator();
             var sums = new Float8Vector("state_sum", allocator);
             var counts = new BigIntVector("state_count", allocator)) {
            sums.allocateNew(4);
            counts.allocateNew(4);
            sums.set(0, 30.0);
            sums.setNull(1);
            sums.set(2, Double.NaN);
            sums.set(3, Double.POSITIVE_INFINITY);
            counts.set(0, 2L);
            counts.set(1, 0L);
            counts.set(2, 1L);
            counts.set(3, 2L);
            sums.setValueCount(4);
            counts.setValueCount(4);
            try (var root = VectorSchemaRoot.of(sums, counts)) {
                root.setRowCount(4);
                var doubles = FlightAggregationStates.readFinal(specification(AggregateSpec.Function.AVG), root);
                assertEquals(15.0, DOUBLE.getDouble(doubles, 0));
                assertTrue(doubles.isNull(1));
                assertTrue(Double.isNaN(DOUBLE.getDouble(doubles, 2)));
                assertEquals(Double.POSITIVE_INFINITY, DOUBLE.getDouble(doubles, 3));

                var realAverage = new AggregateSpec(AggregateSpec.Function.AVG,
                        Optional.of(new FlightColumnHandle("v", "v", REAL)),
                        new FlightColumnHandle("state", "state", RowType.anonymous(List.of(BIGINT, DOUBLE))));
                var reals = FlightAggregationStates.readFinal(realAverage, root);
                assertEquals((long) Float.floatToRawIntBits(15.0f), REAL.getLong(reals, 0));
                assertTrue(reals.isNull(1));
                assertTrue(Float.isNaN(Float.intBitsToFloat((int) REAL.getLong(reals, 2))));
                assertEquals((long) Float.floatToRawIntBits(Float.POSITIVE_INFINITY), REAL.getLong(reals, 3));
            }
        }
    }

    /** Preserves nullable REAL sums and narrows the DOUBLE accumulation only at output. */
    @Test
    void finishesCompleteRealSums() {
        try (var allocator = new RootAllocator(); var sums = new Float8Vector("state", allocator)) {
            sums.allocateNew(2);
            sums.set(0, 2.0 * Float.MAX_VALUE);
            sums.setNull(1);
            sums.setValueCount(2);
            try (var root = VectorSchemaRoot.of(sums)) {
                root.setRowCount(2);
                var sum = new AggregateSpec(AggregateSpec.Function.SUM,
                        Optional.of(new FlightColumnHandle("v", "v", REAL)),
                        new FlightColumnHandle("state", "state", DOUBLE));
                var block = FlightAggregationStates.readFinal(sum, root);
                assertEquals((long) Float.floatToRawIntBits(Float.POSITIVE_INFINITY), REAL.getLong(block, 0));
                assertTrue(block.isNull(1));
            }
        }
    }

    /** Checks nullable DOUBLE sums and integral extrema preserve their scalar states. */
    @Test
    void readsScalarStates() {
        try (var allocator = new RootAllocator(); var sums = new Float8Vector("state", allocator)) {
            sums.allocateNew(2);
            sums.set(0, 12.5);
            sums.setNull(1);
            sums.setValueCount(2);
            try (var root = VectorSchemaRoot.of(sums)) {
                root.setRowCount(2);
                var sum = new AggregateSpec(AggregateSpec.Function.SUM, Optional.of(DOUBLE_INPUT),
                        new FlightColumnHandle("state", "state", DOUBLE));
                var block = FlightAggregationStates.read(sum, root);
                assertEquals(12.5, DOUBLE.getDouble(block, 0));
                assertTrue(block.isNull(1));
                assertThrows(IllegalStateException.class,
                        () -> FlightAggregationStates.read(specification(AggregateSpec.Function.MIN), root));
            }
        }
    }

    /** Checks floating maxima restore signs, infinities, NaN, NULL and signed zero. */
    @Test
    void restoresFloatingMaximumStates() {
        try (var allocator = new RootAllocator();
             var doubles = new Float8Vector("state", allocator);
             var reals = new Float4Vector("state", allocator)) {
            double[] values = {-20.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.0};
            doubles.allocateNew(6);
            reals.allocateNew(6);
            for (int i = 0; i < values.length; i++) {
                doubles.set(i, values[i]);
                reals.set(i, (float) values[i]);
            }
            doubles.setNull(5);
            reals.setNull(5);
            for (var vector : List.<org.apache.arrow.vector.FieldVector>of(doubles, reals)) {
                vector.setValueCount(6);
                var type = vector == doubles ? DOUBLE : REAL;
                var input = new FlightColumnHandle("v", "v", type);
                var specification = new AggregateSpec(AggregateSpec.Function.MAX, Optional.of(input),
                        new FlightColumnHandle("state", "state", type));
                try (var root = VectorSchemaRoot.of(vector)) {
                    root.setRowCount(6);
                    var block = FlightAggregationStates.read(specification, root);
                    for (int row = 0; row < values.length; row++) {
                        double actual = type.equals(DOUBLE) ? DOUBLE.getDouble(block, row)
                                : Float.intBitsToFloat((int) REAL.getLong(block, row));
                        assertEquals(Double.doubleToLongBits(-values[row]), Double.doubleToLongBits(actual));
                    }
                    assertTrue(block.isNull(5));
                    assertTrue(FlightAggregationStates.empty(specification).isNull(0));
                }
            }
        }
    }

    /** Checks short and long decimal extrema remain exact and reject malformed states. */
    @Test
    void preservesDecimalExtremaStates() {
        for (var type : List.of(createDecimalType(18, 2), createDecimalType(19, 3), createDecimalType(38, 18))) {
            try (var allocator = new RootAllocator();
                 var values = new DecimalVector("state", allocator, type.getPrecision(), type.getScale())) {
                values.allocateNew(2);
                BigDecimal value = new BigDecimal("90071992547409.933").setScale(type.getScale(), java.math.RoundingMode.DOWN);
                values.set(0, value);
                values.setNull(1);
                values.setValueCount(2);
                var input = new FlightColumnHandle("v", "v", type);
                try (var root = VectorSchemaRoot.of(values)) {
                    root.setRowCount(2);
                    for (var function : List.of(AggregateSpec.Function.MIN, AggregateSpec.Function.MAX)) {
                        var specification = new AggregateSpec(function, Optional.of(input),
                                new FlightColumnHandle("state", "state", type));
                        var block = FlightAggregationStates.read(specification, root);
                        var unscaled = type.isShort() ? java.math.BigInteger.valueOf(type.getLong(block, 0))
                                : ((io.trino.spi.type.Int128) type.getObject(block, 0)).toBigInteger();
                        assertEquals(value.unscaledValue(), unscaled);
                        assertTrue(block.isNull(1));
                        assertTrue(FlightAggregationStates.empty(specification).isNull(0));
                    }
                }
            }
        }
        var type = createDecimalType(18, 2);
        try (var allocator = new RootAllocator(); var values = new DecimalVector("state", allocator, 18, 2)) {
            values.allocateNew(1);
            values.set(0, new BigDecimal("0.00"));
            values.getDataBuffer().setLong(0, 1_000_000_000_000_000_000L);
            values.setValueCount(1);
            var input = new FlightColumnHandle("v", "v", type);
            var specification = new AggregateSpec(AggregateSpec.Function.MIN, Optional.of(input),
                    new FlightColumnHandle("state", "state", type));
            try (var root = VectorSchemaRoot.of(values)) {
                root.setRowCount(1);
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(specification, root));
            }
        }
    }

    /** Checks compact decimal fields require matching type metadata and in-range unscaled values. */
    @Test
    void preservesCompactDecimalExtremaStates() {
        for (int precision : List.of(9, 18)) {
            var type = createDecimalType(precision, 2);
            var input = new FlightColumnHandle("v", "v", type);
            var specification = new AggregateSpec(AggregateSpec.Function.MAX, Optional.of(input),
                    new FlightColumnHandle("state", "state", type));
            var field = new org.apache.arrow.vector.types.pojo.Field("state",
                    new org.apache.arrow.vector.types.pojo.FieldType(true,
                            new org.apache.arrow.vector.types.pojo.ArrowType.Int(precision == 9 ? 32 : 64, true), null,
                            java.util.Map.of("decimal.precision", String.valueOf(precision), "decimal.scale", "2")), null);
            try (var allocator = new RootAllocator();
                 var vector = (org.apache.arrow.vector.BaseIntVector) field.createVector(allocator);
                 var batch = VectorSchemaRoot.of(vector)) {
                vector.allocateNew();
                vector.setWithPossibleTruncate(0, -1234);
                vector.setNull(1);
                batch.setRowCount(2);
                var result = FlightAggregationStates.read(specification, batch);
                assertEquals(-1234L, type.getLong(result, 0));
                assertTrue(result.isNull(1));

                vector.setWithPossibleTruncate(0, precision == 9 ? 1_000_000_000L : 1_000_000_000_000_000_000L);
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(specification, batch));
                var wrongScale = createDecimalType(precision, 3);
                var incompatible = new AggregateSpec(AggregateSpec.Function.MAX,
                        Optional.of(new FlightColumnHandle("v", "v", wrongScale)),
                        new FlightColumnHandle("state", "state", wrongScale));
                assertThrows(IllegalStateException.class, () -> FlightAggregationStates.read(incompatible, batch));
            }
        }
    }

    /**
     * Creates a supported numeric contract.
     *
     * @param function logical aggregate
     * @return aggregate specification
     */
    private static AggregateSpec specification(AggregateSpec.Function function) {
        if (function == AggregateSpec.Function.SUM) {
            return new AggregateSpec(function, Optional.of(DOUBLE_INPUT),
                    new FlightColumnHandle("state", "state", DOUBLE));
        }
        return new AggregateSpec(function, Optional.of(LONG_INPUT),
                new FlightColumnHandle("state", "state", function == AggregateSpec.Function.AVG ? AVERAGE_TYPE : BIGINT));
    }
}
