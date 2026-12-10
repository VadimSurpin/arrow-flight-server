# ADR 0013. Preserve Trino numeric semantics across Flight endpoints

**Accepted.** Aggregate eligibility depends on the physical input, the Arrow value actually returned and the way Trino merges it. Matching SQL function names alone is insufficient.

Trino evaluates integral `SUM` locally to preserve its BIGINT overflow behavior. An implicit cast to DOUBLE can lose integer precision, and casting to DECIMAL changes overflow semantics. Explicit casts in user SQL retain their meaning. Decimal `SUM` and `AVG` also stay in Trino. A positive subtotal can overflow on Flight before another endpoint returns a negative subtotal that brings the final value back into range.

Decimal `MIN` and `MAX` can use Flight because they select an existing value. The reader must preserve precision and scale for both Arrow decimals and compact integer encodings. A mismatched stream after an accepted plan is a read error. The connector checks every aggregate in the request before accepting it. [Aggregate eligibility](../integrations/trino-native.md).
