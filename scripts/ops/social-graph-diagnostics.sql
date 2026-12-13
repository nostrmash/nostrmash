-- Run with psql -X -v ON_ERROR_STOP=1 -v target=<64-hex public key>.
-- Output is aggregate only. Limits describe a prefix sample, never the whole graph.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '1500ms';
SET LOCAL lock_timeout = '150ms';

SELECT now() AS observed_at, pg_is_in_recovery() AS on_replica;

-- The due index starts with next_eligible_at. Group only the oldest slice.
WITH due AS MATERIALIZED (
    SELECT pubkey, hop, attempts, last_fetched_at, next_eligible_at
    FROM contact_list_crawl
    WHERE next_eligible_at <= now()
    ORDER BY next_eligible_at, hop, pubkey
    LIMIT 1000
)
SELECT hop, count(*) AS sampled_due, count(*) FILTER (WHERE attempts = 0) AS never_attempted,
       min(next_eligible_at) AS oldest_due, max(last_fetched_at) AS last_recorded_in_sample
FROM due GROUP BY hop ORDER BY hop;

-- Limit each target's fan-in before joining winners. A sentinel precludes a
-- misleading exact total. This checks only legacy stored/projected state.
WITH incoming AS MATERIALIZED (
    SELECT follower_pubkey, source_event_id
    FROM follower_edges
    WHERE followed_pubkey = :'target'
    ORDER BY follower_pubkey LIMIT 1001
), checks AS (
    SELECT count(*) AS sampled,
           count(*) FILTER (WHERE e.follower_pubkey = :'target') AS self_edges,
           count(*) FILTER (
               WHERE e.source_event_id IS DISTINCT FROM c.event_id
                  OR e.source_event_id IS DISTINCT FROM r.event_id
           ) AS provenance_mismatch
    FROM incoming e
    LEFT JOIN contact_lists_latest c ON c.pubkey = e.follower_pubkey
    LEFT JOIN replaceable_state r ON r.pubkey = e.follower_pubkey AND r.kind = 3 AND r.d_tag = ''
)
SELECT s.pubkey IS NOT NULL AS stats_present, s.follower_count AS stored_raw,
       checks.sampled > 1000 AS over_budget,
       CASE WHEN checks.sampled <= 1000 THEN checks.sampled END AS indexed_raw,
       self_edges AS sampled_self_edges, provenance_mismatch AS sampled_provenance_mismatches
FROM checks LEFT JOIN profile_public_stats s ON s.pubkey = :'target';
ROLLBACK;
