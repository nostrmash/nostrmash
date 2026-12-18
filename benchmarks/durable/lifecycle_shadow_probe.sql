-- This bounded study emits counts, not source content, IDs or hashes.
-- Supply two disjoint UTC starts as psql variables. Confirm the live allow
-- lease before planning and again before executing. Use plan_only=true to
-- check the indexed kind/time cohort and each point lookup before measuring.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '1500ms';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;

\if :plan_only
EXPLAIN (COSTS OFF)
\endif
WITH lanes AS MATERIALIZED (
  SELECT w.cut, k.kind, e.id, e.pubkey, e.created_at, pg_column_size(e.raw_json) AS bytes,
    CASE WHEN k.kind=1 AND length(trim(e.content))>=40 THEN md5(lower(trim(e.content))) END AS fp
  FROM (VALUES (:'first'::timestamptz),(:'second'::timestamptz)) w(cut)
  CROSS JOIN (VALUES (0),(1),(3),(7),(10002),(30311)) k(kind)
  CROSS JOIN LATERAL (
    SELECT id, pubkey, created_at, raw_json, content FROM events
    WHERE kind=k.kind AND first_seen_at>=w.cut AND first_seen_at<w.cut+interval '2 minutes'
    ORDER BY first_seen_at,id LIMIT 33
  ) e
), fp_groups AS MATERIALIZED (
  SELECT cut,fp,count(*) AS copies,count(distinct pubkey) AS signers
  FROM lanes WHERE fp IS NOT NULL GROUP BY cut,fp
)
SELECT to_char(s.cut AT TIME ZONE 'UTC','HH24:MI'),s.kind,count(*),count(distinct s.pubkey),
  sum(s.bytes), count(*) FILTER(WHERE s.cut-to_timestamp(s.created_at)>interval '1 hour'),
  count(*) FILTER(WHERE EXISTS(SELECT FROM replaceable_event_purge q WHERE q.event_id=s.id OFFSET 0)),
  count(*) FILTER(WHERE EXISTS(SELECT FROM spam_accounts a WHERE a.pubkey=s.pubkey OFFSET 0)),
  count(*) FILTER(WHERE f.copies>1), count(*) FILTER(WHERE f.signers>1),
  sum((SELECT count(*) FROM (SELECT 1 FROM event_relays r WHERE r.event_id=s.id LIMIT 17) x)),
  sum((SELECT count(*) FROM (SELECT 1 FROM applied_stat_deltas d WHERE d.event_id=s.id LIMIT 33) x))
FROM lanes s LEFT JOIN fp_groups f ON (f.cut,f.fp)=(s.cut,s.fp) GROUP BY s.cut,s.kind ORDER BY s.cut,s.kind;
ROLLBACK;
