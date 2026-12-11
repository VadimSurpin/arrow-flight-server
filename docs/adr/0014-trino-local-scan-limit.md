# ADR 0014. Apply local limits and partial Top-N to Flight scans

## Unordered LIMIT

**Accepted.** Trino keeps the final `LIMIT` for the query. The Flight connector may also cap each eligible split at that same number of rows and close its Arrow stream as soon as the cap is reached. The connector reports the limit as non-guaranteed through `applyLimit` so that Trino 446 retains the final operator.

An unordered `LIMIT 10` can return any ten qualifying rows. Capping each split at ten preserves enough rows for the final limit whenever the input has at least ten qualifying rows. If one split has three qualifying rows, another split can supply the remaining seven. A fixed quota divided across splits could return too few rows when the data is unevenly distributed.

Apply the local cap to a plain scan after all filters that belong below the limit. If a residual filter still needs to run below the limit in Trino, Trino must read until it finds enough qualifying rows. Filters and aggregates above the limit must stay above it, including when a subquery establishes the limit.

The page source returns only the needed rows from the last Arrow batch and releases the stream without requesting another batch. This can avoid reading and converting later batches. Batches that Flight has already prepared or sent can still contain excess rows. Keeping the optimization in the reader lets it work with the existing Flight SQL and ticket contracts and avoids coordination between endpoints.

## Ordered LIMIT

**Accepted.** Each Flight endpoint evaluates `ORDER BY … LIMIT N` in DuckDB. Trino retains the global Top-N through the stock Trino 446 `applyTopN` API with `topNGuaranteed = false`. A row outside its endpoint's Top-N already has at least N rows ahead of it under the same comparison, so the global Top-N can be computed from the endpoint candidates. With eight endpoints and a limit of ten, Flight returns at most 80 rows.

This follows the partial Top-N model in the Spark DataSource V2 API. Its `SupportsPushDownTopN` contract lets a source produce local candidates while Spark evaluates Top-N again. The same division of work fits Trino's connector contract and requires no engine patch. [Spark DataSource V2 contract](https://spark.apache.org/docs/3.5.8/api/java/org/apache/spark/sql/connector/read/SupportsPushDownTopN.html).

We also considered sorting the entire input at each endpoint and letting Trino merge ordered Arrow streams and cancel them after N rows. Early cancellation can avoid reading later batches, while DuckDB may already have sorted the full input. Local Top-N gives DuckDB a bounded operation, caps the rows returned by each endpoint, and lets Trino reuse its existing Top-N operator.

The connector uses the leading `flight_local_topn` SQL hint to request endpoint-local semantics explicitly and sends the sort direction and NULL placement for every key. An older Flight server can ignore the hint because Trino still evaluates the final Top-N. Eligibility is limited to plain scans with physical integral or DECIMAL sort keys and no residual filter below the Top-N. The hint applies only to plain scans and carries no offset.

The optimization is enabled by default and can be disabled for a query session with `SET SESSION flight.topn_pushdown = false` for a catalog named `flight`.

## LIMIT with OFFSET

Trino 446 rewrites `OFFSET M LIMIT N` to an offset above a limit of `M + N` when the sum fits in a BIGINT. The same connector hooks receive the combined bound. An unordered scan caps each split at that bound, and an ordered scan can request a local Top-N of that size in DuckDB. For example, `OFFSET 100 LIMIT 10` can request up to 110 candidates per endpoint. Trino applies the offset once to the combined result. An offset without a limit imposes no local row cap.
