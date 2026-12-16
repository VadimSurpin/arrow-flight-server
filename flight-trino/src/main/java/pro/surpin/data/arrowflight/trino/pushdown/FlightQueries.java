package pro.surpin.data.arrowflight.trino.pushdown;

import pro.surpin.data.arrowflight.trino.metadata.FlightAggregation;
import pro.surpin.data.arrowflight.trino.metadata.FlightColumnHandle;
import pro.surpin.data.arrowflight.trino.metadata.FlightTableHandle;

import pro.surpin.data.arrowflight.client.expr.SqlRenderer;
import pro.surpin.data.arrowflight.client.model.Field;
import pro.surpin.data.arrowflight.client.query.TableScan;

import java.util.List;
import java.util.ArrayList;
import java.util.StringJoiner;

/** Builds the Flight server query for a Trino table scan. */
public final class FlightQueries {
    /** Prevents construction of a utility class. */
    private FlightQueries() { }

    /**
     * Builds the query for a table handle.
     *
     * @param table table handle with pushed projection and filter
     * @param columnQuote identifier quote
     * @return SQL text
     */
    public static String select(FlightTableHandle table, String columnQuote) {
        return select(table, columnQuote, null);
    }

    /**
     * Requests aggregates for whole groups from a single Flight plan.
     *
     * @param table input table
     * @param aggregation aggregate contracts and all physical grouping columns
     * @param key grouping column used to keep equal keys on the same endpoint
     * @param columnQuote identifier quote
     * @return SQL with the complete-groups hint
     */
    public static String complete(FlightTableHandle table, FlightAggregation aggregation, String key, String columnQuote) {
        return "/*+ complete_groups(" + key + ") */ " + select(table.withAggregation(aggregation), columnQuote);
    }

    /**
     * Builds a scan with an additional partition predicate.
     * @param table table handle with pushed projection and filter
     * @param columnQuote identifier quote
     * @param predicate partition predicate, or null for the whole scan
     * @return SQL text
     */
    public static String select(FlightTableHandle table, String columnQuote, String predicate) {
        SqlRenderer renderer = new SqlRenderer(columnQuote);
        String source = renderer.quoteIdentifier(table.remoteSchema()) + "."
                + renderer.quoteIdentifier(table.remoteTable());
        TableScan scan = TableScan.forTable(source, columnQuote);
        List<String> columns = table.columns()
                .map(list -> list.stream().map(FlightColumnHandle::remoteName).toList())
                .orElse(List.of());
        String where = FlightFilters.toExpr(table.constraint()).map(renderer::render).orElse(null);
        if (!table.predicates().isEmpty()) {
            var conjuncts = table.predicates();
            int first = where == null ? 1 : 0;
            StringBuilder combined = new StringBuilder("(".repeat(conjuncts.size() - first));
            combined.append(where == null ? conjuncts.getFirst() : where);
            for (int index = first; index < conjuncts.size(); index++) {
                combined.append(") AND (").append(conjuncts.get(index)).append(')');
            }
            where = combined.toString();
        }
        if (predicate != null) {
            where = where == null ? predicate : "(" + where + ") AND (" + predicate + ")";
        }
        if (table.aggregation().isPresent()) {
            var aggregation = table.aggregation().orElseThrow();
            if (where == null && aggregation.groupingColumns().isEmpty()
                    && aggregation.aggregates().stream().anyMatch(aggregate -> aggregate.filter().isPresent())) {
                // Force row evaluation: footer statistics cannot evaluate an aggregate mask.
                where = "TRUE";
            }
            List<String> expressions = new ArrayList<>(aggregation.groupingColumns().stream()
                    .map(column -> renderer.quoteIdentifier(column.remoteName())).toList());
            aggregation.aggregates().forEach(aggregate -> aggregate.remoteAggregates().forEach(remote -> {
                        String input = remote.input().map(column -> column.expression() == null
                                ? renderer.quoteIdentifier(column.remoteName()) : column.expression()).orElse("*");
                        if (aggregate.filter().isPresent()) {
                            var mask = aggregate.filter().get();
                            String condition = mask.expression() == null ? renderer.quoteIdentifier(mask.remoteName()) : mask.expression();
                            input = "CASE WHEN " + condition + " THEN " + (input.equals("*") ? "1" : input) + " END";
                            if (remote.function() == pro.surpin.data.arrowflight.trino.metadata.AggregateSpec.RemoteFunction.SUM
                                    && remote.input().isPresent()
                                    && remote.input().get().type() instanceof io.trino.spi.type.DecimalType decimal) {
                                input = "CAST(" + input + " AS DECIMAL(" + decimal.getPrecision() + "," + decimal.getScale() + "))";
                            }
                        }
                        input = switch (remote.inputCast()) {
                            case NONE -> input;
                            case DOUBLE -> "CAST(" + input + " AS DOUBLE)";
                            case NEGATE -> "-(" + input + ")";
                            case CHARACTER_LENGTH -> input + ", "
                                    + ((io.trino.spi.type.CharType) remote.input().orElseThrow().type()).getLength();
                        };
                        expressions.add(remote.function().name() + "(" + input + ") AS "
                                + renderer.quoteIdentifier(remote.output().remoteName()));
                    }));
            String sql = "SELECT " + String.join(", ", expressions) + " FROM " + source;
            if (where != null) {
                sql += " WHERE " + where;
            }
            if (!aggregation.groupingColumns().isEmpty()) {
                sql += " GROUP BY " + String.join(", ", aggregation.groupingColumns().stream()
                        .map(column -> renderer.quoteIdentifier(column.remoteName())).toList());
            }
            return sql;
        }
        if (table.columns().isPresent() && table.columns().get().stream().anyMatch(column -> column.expression() != null)) {
            String projection = String.join(", ", table.columns().get().stream().map(column -> column.expression() == null
                    ? renderer.quoteIdentifier(column.remoteName())
                    : column.expression() + " AS " + renderer.quoteIdentifier(column.remoteName())).toList());
            return "SELECT " + projection + " FROM " + source + (where == null ? "" : " WHERE " + where);
        }
        scan.probe(where, columns, null, null, new Field[0]);
        String sql = scan.getQueryStatement().trim();
        if (table.topN().isEmpty()) {
            return sql;
        }
        var topN = table.topN().orElseThrow();
        var ordering = new StringJoiner(", ", " ORDER BY ", "");
        for (var key : topN.keys()) {
            String order = switch (key.order()) {
                case ASC_NULLS_FIRST -> " ASC NULLS FIRST";
                case ASC_NULLS_LAST -> " ASC NULLS LAST";
                case DESC_NULLS_FIRST -> " DESC NULLS FIRST";
                case DESC_NULLS_LAST -> " DESC NULLS LAST";
            };
            ordering.add(renderer.quoteIdentifier(key.column()) + order);
        }
        return "/*+ flight_local_topn */ " + sql + ordering + " LIMIT " + topN.limit();
    }
}
