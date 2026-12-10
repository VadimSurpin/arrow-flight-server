# ADR 0011. Expose partial aggregation in the Trino 446 planner

**Accepted.** Each Flight endpoint can aggregate its own files. If two endpoints both see the same group, their rows still need a merge. For example, an endpoint with one non-null value and another with nine must contribute different weights to an average.

The stock `ConnectorMetadata.applyAggregation` hook replaces an aggregation with a scan supplying its result. Returning an average per endpoint through that hook would produce duplicate group keys or incorrect averages. Sending raw rows preserves semantics, but transfers every matching value to Trino.

We added an optional `applyPartialAggregation` hook and planner rule to pinned Trino 446. For an eligible scan, the connector requests scalar components such as `SUM(x)` and `COUNT(x)` and translates the Arrow columns into the intermediate type expected by that Trino aggregate. Trino retains the final merge, including global empty-input handling. Other connectors inherit a hook that declines the transformation. Flight users opt in per session.

This ties state serialization and the optimizer rule to an engine revision. Upgrading Trino requires checking the state layout and comparing plans, result types, values and errors with native evaluation. [Patch and build notes](../integrations/trino-fork-notes.md).
