# Author-recent retention qualification

The migrated PostgreSQL fixture reproduced SQLSTATE 40P01 with reciprocal transaction ShareLock waits. One transaction held an `author_recent_events` row while the other held a different child row through the `events` FK cascade. Advancing the real cap and superseded-delete statements then closed the cycle. The age pass also deletes batches of the same child rows and can participate in the same lock order.

The order for these paths is lifecycle authority, transaction-scoped delete-domain try-lock, then victim rows. No victim locks are taken on a failed try-lock. The scheduled job yields for one to three seconds between deferrals with a finite retry budget. Other writer and retention paths keep their normal lock domains. Each 40P01 retry opens a new transaction and claims lifecycle authority again. There are at most two retries inside the existing batch deadline. A permanent SQL error is returned immediately.

The scheduled age phase drains to its cutoff before cap traversal. The cap phase uses a fixed recent-touch cutoff and advances in author-key order, including across pages that delete zero rows. The transaction retains its page when the victim or offender limit may have truncated work. Within an author's excess, older projection touches are deleted first so a partial batch cannot remove the author's only recent touch and strand its remaining victims. The retained order is still the newest 200 by created time and event ID, using the existing tie order. Restart restarts the bounded scan over current rows. The governor still performs one bounded age batch and cap page per call.

## Disposable verification

```sh
go test ./internal/store/retention ./internal/store ./internal/jobs ./internal/metrics ./internal/worker/runtime -run 'Test.*(Retention|PruneAuthorRecent|PurgeSuperseded|AuthorRecent)' -v -count=1
make sqlc-check
```

With disposable PostgreSQL 18.7 Alpine and the upstream migrations, the original interleaving produced exactly one 40P01. The guarded version returned a deferral in each conflicting delete path while an ordinary insert still committed. The cap deleted two children, then superseded retention deleted the two old parents. The canonical winner and unrelated event remained. A separate 5,102-author fixture proved that the former 5,000-author selection missed the offender, and that keyset traversal crossed an empty page, recovered after a partially committed batch and deleted exactly five cap victims. Its newest 200 ties survived. The age pass deleted one expired cold row, leaving 201 still within the age horizon. The tests also exercise a canceled context, successful retry on a new transaction, exhaustion, permanent failure, and a committed age batch followed by a failed cap cycle. That partial cycle records its rows and leaves the completion timestamp untouched. A later empty drain records completion.

A separate actual-plan comparison used 364,710 projected rows across 7,200 authors. The original cap statement took 374 ms. The two keyset pages took 142 and 47 ms, with zero executor temp blocks. These timings are from a disposable fixture, separate from the exact-victim tests.

## Read-only production verification

Run against the qualified worker with the existing role and statement limits. Scope database logs to the two retention paths and record deadlocks, deferrals, and batch durations. The cycle counters and completion timestamp distinguish a live batch loop from a complete drain.

```promql
sum by (target, result) (
  increase(nostrmash_retention_cycles_total{target=~"author_recent_events|replaceable_events"}[24h])
)
```

```promql
time() - nostrmash_retention_last_success_timestamp_seconds{target=~"author_recent_events|replaceable_events"}
```

```sql
SELECT to_timestamp(created_at) AS oldest_projected_event
FROM author_recent_events
ORDER BY created_at ASC
LIMIT 1;

-- Advance :after_author between bounded pages. Use a single UTC :touched_since
-- for the audit. This query reports counts only.
WITH touched AS MATERIALIZED (
    SELECT DISTINCT author_pubkey
    FROM author_recent_events
    WHERE author_pubkey > :'after_author'
      AND projected_at >= :'touched_since'::timestamptz
    ORDER BY author_pubkey
    LIMIT 5000
)
SELECT max(author_pubkey) AS next_author, count(*) AS authors_scanned,
       count(*) FILTER (WHERE EXISTS (
           SELECT FROM author_recent_events a
           WHERE a.author_pubkey = touched.author_pubkey
           OFFSET 200 LIMIT 1
       )) AS above_cap
FROM touched;
```

Compare oldest eligible age, per-page counts, lock waits, and eligible queue debt at matched load. Require 12 consecutive six-hour author drains and 72 hourly parent drains before extending to the seven-day programme gate. The production time windows have not been run in the disposable fixture.

Roll back on blocked normal writers, a new paired deadlock, missed cadence, growing eligible debt, row parity loss or canonical visibility differences. Use the established operator safety procedure to freeze suspect deletion if necessary. A code rollback cannot restore removed rows. In a mixed-version window an old worker can bypass the new exclusion, so evaluate the deadlock gate after both jobs run the qualified build. The cycle-aware targets continue to export the existing alert metrics with cycle-level health. Any shared alert annotation or rollout changes belong in coordinator-owned follow-up.
