package pro.surpin.data.arrowflight.server.services;

import org.jooq.DSLContext;
import org.jooq.Param;
import org.jooq.Select;
import org.jooq.SortOrder;
import org.jooq.impl.DSL;
import org.jooq.impl.QOM.NullOrdering;

import java.util.ArrayList;
import java.util.List;

/**
 * An endpoint-local Top-N requested via a leading Flight SQL hint.
 *
 * @param keys physical sort keys in query order
 * @param limit maximum rows for this endpoint
 */
public record LocalTopN(List<Key> keys, long limit) {
    static final String HINT = "/*+ flight_local_topn */";

    /**
     * A physical sort key with explicit comparison direction and null placement.
     *
     * @param column physical column name
     * @param ascending whether to sort in ascending order
     * @param nullsFirst whether nulls precede non-null values
     */
    public record Key(String column, boolean ascending, boolean nullsFirst) { }

    /**
     * Validates the ordering and limit of a hinted scan.
     *
     * @param select parsed SELECT statement
     * @param context SQL context used to check physical column references
     * @return the local Top-N for the scan
     */
    static LocalTopN parse(Select<?> select, DSLContext context) {
        if (select.$distinct() || !select.$distinctOn().isEmpty() || select.$offset() != null
                || select.$limitPercent() || select.$limitWithTies() || select.$orderBy().isEmpty()
                || !(select.$limit() instanceof Param<?> parameter)
                || !(parameter.getValue() instanceof Integer || parameter.getValue() instanceof Long)) {
            throw new IllegalArgumentException("Flight local Top-N requires ORDER BY and an integer LIMIT on a plain scan");
        }
        long limit = ((Number) parameter.getValue()).longValue();
        if (limit < 0) {
            throw new IllegalArgumentException("Flight local Top-N requires a non-negative LIMIT");
        }
        List<Key> keys = new ArrayList<>();
        for (var sort : select.$orderBy()) {
            var field = sort.$field();
            var name = field.getQualifiedName();
            var direction = sort.$sortOrder();
            var nullOrdering = sort.$nullOrdering();
            if (name.qualified() || !context.render(field).equals(context.render(DSL.field(name)))
                    || (direction != SortOrder.ASC && direction != SortOrder.DESC) || nullOrdering == null) {
                throw new IllegalArgumentException("Flight local Top-N requires physical columns with explicit null ordering");
            }
            keys.add(new Key(name.last(), direction == SortOrder.ASC, nullOrdering == NullOrdering.NULLS_FIRST));
        }
        return new LocalTopN(List.copyOf(keys), limit);
    }
}
