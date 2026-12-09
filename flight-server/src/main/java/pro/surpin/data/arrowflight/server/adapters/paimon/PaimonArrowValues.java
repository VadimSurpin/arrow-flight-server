package pro.surpin.data.arrowflight.server.adapters.paimon;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.paimon.data.InternalRow;

import java.util.List;

/** Writes supported Paimon column values into Arrow vectors. */
final class PaimonArrowValues {
    /** Prevents construction. */
    private PaimonArrowValues() {
    }

    /**
     * Writes one row into the destination vectors.
     *
     * @param columns Arrow columns in table order
     * @param index destination row index
     * @param row source row
     */
    static void writeRow(List<FieldVector> columns, int index, InternalRow row) {
        for (int column = 0; column < columns.size(); column++) {
            writeValue(columns.get(column), index, row, column);
        }
    }

    /**
     * Writes a nullable Paimon column value.
     *
     * @param vector destination vector
     * @param index destination row index
     * @param row source row
     * @param column source column index
     */
    private static void writeValue(FieldVector vector, int index, InternalRow row, int column) {
        if (row.isNullAt(column)) {
            vector.setNull(index);
            return;
        }
        switch (vector) {
            case BitVector v -> v.setSafe(index, row.getBoolean(column) ? 1 : 0);
            case TinyIntVector v -> v.setSafe(index, row.getByte(column));
            case SmallIntVector v -> v.setSafe(index, row.getShort(column));
            case IntVector v -> v.setSafe(index, row.getInt(column));
            case BigIntVector v -> v.setSafe(index, row.getLong(column));
            case Float4Vector v -> v.setSafe(index, row.getFloat(column));
            case Float8Vector v -> v.setSafe(index, row.getDouble(column));
            case DateDayVector v -> v.setSafe(index, row.getInt(column));
            case VarCharVector v -> v.setSafe(index, row.getString(column).toBytes());
            case VarBinaryVector v -> v.setSafe(index, row.getBinary(column));
            case DecimalVector v -> v.setSafe(index,
                    row.getDecimal(column, v.getPrecision(), v.getScale()).toBigDecimal());
            case TimeStampVector v -> writeTimestamp(v, index, row, column);
            default -> throw new IllegalArgumentException("Unsupported Paimon Arrow vector " + vector.getMinorType());
        }
    }

    /**
     * Writes a timestamp with the precision carried by its Arrow field.
     *
     * @param vector destination vector
     * @param index destination row index
     * @param row source row
     * @param column source column index
     */
    private static void writeTimestamp(TimeStampVector vector, int index, InternalRow row, int column) {
        ArrowType.Timestamp type = (ArrowType.Timestamp) vector.getField().getType();
        boolean millis = type.getUnit() == TimeUnit.MILLISECOND;
        var timestamp = row.getTimestamp(column, millis ? 3 : 9);
        vector.setSafe(index, millis ? timestamp.getMillisecond() : timestamp.toMicros());
    }
}
