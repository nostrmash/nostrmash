-- Optional read-only shadow. Bind :start as a timestamptz literal.
-- Inspect EXPLAIN and stop if a kind/time or head lookup stops using its index.
-- A snapshot loser is an upper exposure, never a dispatch-skipping verdict.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;
WITH source AS MATERIALIZED (
  SELECT x.* FROM unnest(ARRAY[0,3,10002,30311]) k
  CROSS JOIN LATERAL (
    SELECT id, pubkey, kind, created_at
    FROM events
    WHERE kind=k AND first_seen_at>=:start AND first_seen_at<:start+interval '7 minutes'
    ORDER BY first_seen_at,id LIMIT 401
  ) x
), coordinates AS MATERIALIZED (
  SELECT e.*, CASE WHEN e.kind=30311 THEN relay_intel_event_d_tag(e.id) ELSE '' END AS d
  FROM source e
)
SELECT s.kind, count(*) AS sampled,
       count(*) FILTER (WHERE rs.event_id=s.id) AS current_heads,
       count(*) FILTER (WHERE rs.event_id IS NOT NULL AND rs.event_id<>s.id
           AND (rs.created_at>s.created_at OR (rs.created_at=s.created_at AND rs.event_id<s.id)))
           AS strictly_older_than_current,
       count(*) FILTER (WHERE rs.event_id IS NULL) AS missing_head,
       count(*) FILTER (WHERE EXISTS (
           SELECT FROM replaceable_event_purge q WHERE q.event_id=s.id OFFSET 0)) AS queued,
       count(*) FILTER (WHERE rs.event_id<>s.id AND rs.created_at=s.created_at) AS tie_cases
FROM coordinates s
LEFT JOIN replaceable_state rs ON (rs.pubkey,rs.kind,rs.d_tag)=(s.pubkey,s.kind,s.d)
GROUP BY s.kind ORDER BY s.kind;
COMMIT;
