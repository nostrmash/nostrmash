-- Run in psql with -X -v ON_ERROR_STOP=1 against the existing epoch database.
-- Optional paired page: -v after_created=... -v after_id=...
-- Use -v residence_frontier=on to inspect the first 30 minutes crossing the
-- 24-hour residence threshold. Run just before and after the same sweep.
-- To bracket a scheduled sweep, use the same cutoff and frontier_start on
-- both samples. Example -v cutoff=2026-12-16T12:07:57Z
-- -v frontier_start=2026-12-16T11:38:00Z -v residence_frontier=on.
-- A page describes only the inspected prefix. The cursor is an event ID and
-- may be kept privately for the next probe. Do not publish it in reports.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL work_mem = '1MB';
SET LOCAL max_parallel_workers_per_gather = 0;

\if :{?after_created}
\else
\set after_created -9223372036854775808
\endif
\if :{?after_id}
\else
\set after_id ''
\endif
\if :{?residence_frontier}
\else
\set residence_frontier off
\endif

\if :{?cutoff}
\else
SELECT (now()-interval '24 hours')::text AS cutoff \gset
\endif
\if :{?frontier_start}
\else
SELECT (:'cutoff'::timestamptz-interval '30 minutes')::text AS frontier_start \gset
\endif

\if :residence_frontier
WITH crossing AS MATERIALIZED (
    SELECT id, first_seen_at FROM events
    WHERE first_seen_at >= :'frontier_start'::timestamptz
      AND first_seen_at < :'cutoff'::timestamptz
    ORDER BY first_seen_at LIMIT 2000
), page AS MATERIALIZED (
    SELECT p.event_id, p.created_at, p.crawl_retire_wal_bytes
    FROM crossing e JOIN replaceable_event_purge p ON p.event_id=e.id
),
\else
WITH page AS MATERIALIZED (
    SELECT event_id, created_at, crawl_retire_wal_bytes
    FROM replaceable_event_purge
    WHERE (created_at, event_id) > (:'after_created'::bigint, :'after_id'::text)
    ORDER BY created_at, event_id LIMIT 2000
),
\endif
status AS (
    SELECT p.*, e.first_seen_at, e.kind AS e_kind, CASE
        WHEN e.id IS NULL THEN 'gone'
        WHEN EXISTS (SELECT 1 FROM replaceable_state rs WHERE rs.event_id=p.event_id) THEN 'winner'
        WHEN NOT (e.kind = ANY(ARRAY[0,3,10000,10001,10002,10003,10006,10007,10009,10012,10013,10015,
                               10019,10030,10050,10051,10063,10102,30000,30002,30004,30005,30008,
                               30009,30015,30023,30311,30315,34235,34236,39000,39001,39002,39003]))
            THEN 'other_kind'
        WHEN e.first_seen_at >= :'cutoff'::timestamptz THEN 'residence'
        WHEN EXISTS (
            SELECT 1 FROM jobs j WHERE j.idempotency_key='derive_event_bundle:'||e.id
              AND (j.status IN ('pending','running') OR
                   (j.status='dead' AND j.updated_at > now()-interval '7 days'))
        ) THEN 'derive_protected'
        WHEN EXISTS (
            SELECT 1 FROM replaceable_state rs
            WHERE rs.pubkey=e.pubkey AND rs.kind=e.kind AND rs.created_at=e.created_at AND rs.event_id>e.id
              AND rs.d_tag=CASE WHEN e.kind>=30000 AND e.kind<40000 THEN COALESCE((
                SELECT et.value FROM event_tags et
                WHERE et.event_id=e.id AND et.tag_name='d' AND et.value_index=0
                ORDER BY et.tag_index LIMIT 1
              ), '') ELSE '' END
        ) THEN 'winning_tie'
        WHEN EXISTS (
            SELECT 1 FROM relay_intel_repairs r
            WHERE r.winner_event_id=e.id AND r.status IN ('pending','queued','running')
              AND (
                EXISTS (SELECT 1 FROM replaceable_state rs WHERE rs.pubkey=r.pubkey AND rs.kind=r.kind
                        AND rs.d_tag=r.d_tag AND rs.event_id IN (r.winner_event_id,r.loser_event_id))
                OR NOT EXISTS (SELECT 1 FROM replaceable_state rs WHERE rs.pubkey=r.pubkey AND rs.kind=r.kind AND rs.d_tag=r.d_tag)
              )
        ) THEN 'relay_repair'
        ELSE 'eligible'
    END AS reason
    FROM page p LEFT JOIN events e ON e.id=p.event_id
)
SELECT now() AS observed_at, :'cutoff'::timestamptz AS cutoff, e_kind AS kind,
       reason, count(*) AS inspected,
       count(*) FILTER (WHERE crawl_retire_wal_bytes IS NOT NULL) AS scoped_crawl_marked,
       count(*) FILTER (WHERE first_seen_at >= now()-interval '25 hours'
                          AND first_seen_at < :'cutoff'::timestamptz) AS crossed_residence_last_hour,
       min(first_seen_at) AS oldest_source_first_seen,
       CASE WHEN reason = 'eligible'
            THEN extract(epoch FROM (:'cutoff'::timestamptz - min(first_seen_at))) END AS oldest_eligible_seconds
FROM status GROUP BY e_kind, reason ORDER BY e_kind, reason;

\if :residence_frontier
-- A full page of source events makes the queued cohort non-exhaustive.
SELECT 'residence_frontier_source_events', count(*)
FROM (
    SELECT 1 FROM events
    WHERE first_seen_at >= :'frontier_start'::timestamptz
      AND first_seen_at < :'cutoff'::timestamptz
    ORDER BY first_seen_at LIMIT 2000
) AS frontier;
\endif

-- Reconcile with worker result/elapsed counters. Queue DELETEs include
-- unqueued winners and gone rows, so use worker purges for removed events.
SELECT relname, n_tup_ins, n_tup_upd, n_tup_del, n_live_tup, n_dead_tup,
       last_autovacuum, pg_total_relation_size(relid) AS allocated_bytes
FROM pg_stat_user_tables
WHERE relname IN ('events','replaceable_event_purge','applied_stat_deltas','event_relays',
                  'event_tags','follower_edges','search_documents')
ORDER BY relname;

SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint AS insert_lsn_bytes,
       pg_database_size(current_database()) AS database_bytes,
       (SELECT stats_reset FROM pg_stat_database WHERE datname=current_database()) AS stats_reset;
ROLLBACK;
