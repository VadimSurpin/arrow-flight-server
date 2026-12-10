package pro.surpin.data.arrowflight.trino.pushdown;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.StandardFunctions;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.VarcharType;
import pro.surpin.data.arrowflight.client.expr.SqlRenderer;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;

/** Renders the scalar expressions supported by the main Flight SQL server. */
public final class FlightExpressions {
    private static final Set<String> INTEGERS = Set.of(
            StandardTypes.TINYINT, StandardTypes.SMALLINT, StandardTypes.INTEGER, StandardTypes.BIGINT);
    private static final Map<FunctionName, String> ARITHMETIC = Map.of(
            StandardFunctions.ADD_FUNCTION_NAME, "+", StandardFunctions.SUBTRACT_FUNCTION_NAME, "-",
            StandardFunctions.MULTIPLY_FUNCTION_NAME, "*");
    private static final Map<FunctionName, String> COMPARISONS = Map.of(
            StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME, "=",
            StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME, "<>",
            StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME, "<",
            StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, "<=",
            StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME, ">",
            StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, ">=");

    /** Prevents utility construction. */
    private FlightExpressions() { }

    /**
     * Translates an expression over physical scan columns.
     *
     * @param expression typed Trino expression
     * @param assignments physical scan assignments
     * @param quote identifier quote
     * @return SQL when the complete expression can be evaluated remotely
     */
    public static Optional<String> translate(ConnectorExpression expression, Map<String, ColumnHandle> assignments,
                                             String quote) {
        if (expression instanceof Variable variable) {
            if (assignments.get(variable.getName()) instanceof FlightColumnHandle column
                    && column.expression() == null && column.type().equals(variable.getType())) {
                return Optional.of(new SqlRenderer(quote.isEmpty() ? "\"" : quote).quoteIdentifier(column.remoteName()));
            }
            return Optional.empty();
        }
        if (expression instanceof Constant constant) {
            return literal(constant);
        }
        if (!(expression instanceof Call call)) {
            return Optional.empty();
        }
        List<String> sql = new ArrayList<>();
        for (var argument : call.getArguments()) {
            var value = translate(argument, assignments, quote);
            if (value.isEmpty()) {
                return Optional.empty();
            }
            sql.add(value.orElseThrow());
        }
        return render(call, sql);
    }

    /**
     * Validates operand types and renders a supported operation.
     *
     * @param call operation and argument types
     * @param sql complete SQL for each argument
     * @return generated expression when the operation is supported
     */
    private static Optional<String> render(Call call, List<String> sql) {
        var function = call.getFunctionName();
        var args = call.getArguments();
        var type = call.getType();
        if (ARITHMETIC.containsKey(function) && DOUBLE.equals(type) && args.size() == 2
                && args.stream().allMatch(arg -> DOUBLE.equals(arg.getType()))) {
            return Optional.of("(" + String.join(" " + ARITHMETIC.get(function) + " ", sql) + ")");
        }
        if (COMPARISONS.containsKey(function) && BOOLEAN.equals(type) && args.size() == 2) {
            var left = args.get(0).getType();
            var right = args.get(1).getType();
            boolean ordered = left.equals(right) && (INTEGERS.contains(left.getTypeSignature().getBase())
                    || StandardTypes.DATE.equals(left.getTypeSignature().getBase()));
            if (ordered || left instanceof VarcharType && right instanceof VarcharType
                    && (function.equals(StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME)
                    || function.equals(StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME))) {
                return Optional.of("(" + String.join(" " + COMPARISONS.get(function) + " ", sql) + ")");
            }
        }
        if (function.equals(StandardFunctions.LIKE_FUNCTION_NAME) && BOOLEAN.equals(type) && args.size() == 2
                && args.get(0).getType() instanceof VarcharType && args.get(1) instanceof Constant pattern
                && pattern.getValue() instanceof Slice) {
            return Optional.of("(" + sql.get(0) + " LIKE " + sql.get(1) + ")");
        }
        if ((function.equals(new FunctionName("substr")) || function.equals(new FunctionName("substring")))
                && type instanceof VarcharType && args.size() == 3 && args.get(0).getType() instanceof VarcharType
                && args.get(1) instanceof Constant start && start.getValue() instanceof Long position
                && position >= 1 && position <= Integer.MAX_VALUE
                && args.get(2) instanceof Constant length && length.getValue() instanceof Long size
                && size >= 0 && size <= Integer.MAX_VALUE) {
            return Optional.of("SUBSTRING(" + String.join(", ", sql) + ")");
        }
        if (function.equals(new FunctionName("year")) && BIGINT.equals(type)
                && args.size() == 1 && DATE.equals(args.getFirst().getType())) {
            return Optional.of("YEAR(" + sql.getFirst() + ")");
        }
        if (function.equals(StandardFunctions.IS_NULL_FUNCTION_NAME) && BOOLEAN.equals(type) && args.size() == 1) {
            return Optional.of("(" + sql.getFirst() + " IS NULL)");
        }
        if ((function.equals(StandardFunctions.AND_FUNCTION_NAME) || function.equals(StandardFunctions.OR_FUNCTION_NAME))
                && BOOLEAN.equals(type) && args.size() >= 2 && args.stream().allMatch(arg -> BOOLEAN.equals(arg.getType()))) {
            return Optional.of("(" + String.join(function.equals(StandardFunctions.AND_FUNCTION_NAME) ? " AND " : " OR ", sql) + ")");
        }
        if (function.equals(StandardFunctions.CAST_FUNCTION_NAME) && args.size() == 1
                && DOUBLE.equals(type) && REAL.equals(args.getFirst().getType())) {
            return Optional.of("CAST(" + sql.getFirst() + " AS DOUBLE)");
        }
        if (function.equals(new FunctionName("$trino_coalesce")) && (DOUBLE.equals(type) || BOOLEAN.equals(type))
                && args.size() >= 2 && args.stream().allMatch(arg -> type.equals(arg.getType()))) {
            return Optional.of("COALESCE(" + String.join(", ", sql) + ")");
        }
        if (function.equals(new FunctionName("$trino_case")) && (DOUBLE.equals(type) || BOOLEAN.equals(type))
                && args.size() >= 3 && args.size() % 2 == 1 && type.equals(args.getLast().getType())) {
            var result = new StringBuilder("CASE");
            for (int i = 0; i < args.size() - 1; i += 2) {
                if (!BOOLEAN.equals(args.get(i).getType()) || !type.equals(args.get(i + 1).getType())) {
                    return Optional.empty();
                }
                result.append(" WHEN ").append(sql.get(i)).append(" THEN ").append(sql.get(i + 1));
            }
            return Optional.of(result.append(" ELSE ").append(sql.getLast()).append(" END").toString());
        }
        return Optional.empty();
    }

    /**
     * Renders constants for the supported SQL operations.
     *
     * @param constant typed Trino constant
     * @return SQL literal when its value is representable
     */
    private static Optional<String> literal(Constant constant) {
        Object value = constant.getValue();
        if (value == null) {
            return Optional.of("NULL");
        }
        if (constant.getType() instanceof VarcharType && value instanceof Slice slice) {
            String text = slice.toStringUtf8();
            if (!text.contains("\0") && slice.equals(Slices.utf8Slice(text))) {
                return Optional.of("'" + text.replace("'", "''") + "'");
            }
        }
        if (value instanceof Long integer && INTEGERS.contains(constant.getType().getTypeSignature().getBase())) {
            return Optional.of(integer.toString());
        }
        if (DOUBLE.equals(constant.getType()) && value instanceof Double number && Double.isFinite(number)) {
            String sql = number.toString();
            return Optional.of(sql.contains("E") ? sql : sql + "E0");
        }
        if (BOOLEAN.equals(constant.getType()) && value instanceof Boolean bool) {
            return Optional.of(bool ? "TRUE" : "FALSE");
        }
        return Optional.empty();
    }
}
