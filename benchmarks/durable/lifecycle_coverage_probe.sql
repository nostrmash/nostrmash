-- Aggregate screen for old ordinary kind-1 content. Bind :start and :cut
-- as timestamptz literals. Sample a seven-minute FIRST-SEEN interval only.
-- Run EXPLAIN separately with existing lease, stat and plan safeguards.
-- A "no local marker" row still needs closure, enrollment and consumer checks.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;
WITH source AS MATERIALIZED (
  SELECT id,pubkey,created_at,first_seen_at,compact_reply,pg_column_size(raw_json) raw_bytes
  FROM events WHERE kind=1 AND first_seen_at>=:start AND first_seen_at<:start+interval '7 minutes'
  ORDER BY first_seen_at,id LIMIT 401
), marked AS MATERIALIZED (
  SELECT s.*,
    EXISTS(SELECT FROM thread_edges t WHERE t.child_event_id=s.id OFFSET 0) AS reply,
    EXISTS(SELECT FROM event_references r WHERE r.referenced_event_id=s.id OFFSET 0) AS referenced,
    EXISTS(SELECT FROM thread_edges t WHERE t.parent_event_id=s.id OFFSET 0) AS parent,
    EXISTS(SELECT FROM thread_edges t WHERE t.root_event_id=s.id OFFSET 0) AS root,
    EXISTS(SELECT FROM creator_age_replay_targets c WHERE c.event_id=s.id OFFSET 0) AS creator,
    EXISTS(SELECT FROM deletion_events d WHERE d.target_event_id=s.id OFFSET 0) AS deletion_fence
  FROM source s
), aged AS (
  SELECT m.*, h, GREATEST(to_timestamp(created_at),first_seen_at) < :cut-h*interval '1 day' AS old
  FROM marked m CROSS JOIN unnest(ARRAY[30,90,120]) AS h
)
SELECT h AS window_days, count(*) AS sampled,
       count(*) FILTER(WHERE old) AS old_both_clocks,
       count(*) FILTER(WHERE old AND (reply OR referenced OR parent OR root)) AS conversation_marker,
       count(*) FILTER(WHERE old AND creator) AS creator_marker,
       count(*) FILTER(WHERE old AND (compact_reply OR deletion_fence)) AS safety_marker,
       count(*) FILTER(WHERE old AND NOT(reply OR referenced OR parent OR root OR creator OR compact_reply OR deletion_fence)) AS no_local_marker,
       (count(*)=401) AS clipped
FROM aged GROUP BY h ORDER BY h;
COMMIT;
