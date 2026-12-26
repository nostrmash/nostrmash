# Thread summary lock order

On disposable PostgreSQL 18.7, two real summary refresh transactions over the same pair of roots, issued in opposite order, produced reciprocal ShareLock waits on the other transaction and SQLSTATE 40P01 at the summary upsert. Upstream `544d2957` also produced the same error through the regular multi-root refresh. The checked-in test recreates both the inverted control and the now ordered writer.

```sh
TEST_DATABASE_URL=... go test -race ./internal/derivation -run 'ThreadSummary|ProducerReference' -count=1 -v
```

Each transaction gathers its existing root and parent IDs. The patch orders summary writes by root event ID so concurrent writers acquire overlapping summary rows in the same order. The transaction boundaries, summary inputs and visibility predicates are unchanged. Producer reference locks stay before the summary writes. There is no new global or advisory lock. Coordinate any residual lock graph with the database reliability owner. The Work B retention deadlock has a different graph. A production event that presents the same failing statement still needs its own PostgreSQL DETAIL and CONTEXT before attribution.

Qualify on seven stable days by tracking SQLSTATE 40P01 at the summary upsert, suite parity and the bundle terminal-failure signal. Compare matched worker latency, transaction waits and queue age. For individual failed receipts, use the standard worker retry first. For a terminal receipt, inspect the exact canonical source and its current deletion and visibility status, approve at most one replay at a time, and verify summary counts from the same source and pinned time. Revert on parity drift, unexpected blocking or sustained queue growth. Stop any replay independently.
