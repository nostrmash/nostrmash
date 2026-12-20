\set ON_ERROR_STOP on
-- Run as a read-only observer after a supervised slice. Withheld shadows
-- retain voters and sparse counts. A changed snapshot requires a new
-- comparison. This audit never certifies or modifies the publication.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '2500ms';
SET LOCAL lock_timeout = '150ms';
SET LOCAL work_mem = '24MB';
SET LOCAL max_parallel_workers_per_gather = 0;
SET LOCAL enable_hashagg = off;
SELECT generation,phase,invalidated,snapshot_at,electorate_at,published_at,expires_at,
       moderation_revision=m.revision AS same_moderation,
       EXISTS (SELECT FROM qualified_audience_count_seal c WHERE c.generation=p.generation) AS sealed,
       (SELECT count(*) FROM (SELECT pubkey FROM qualified_audience_dirty_targets LIMIT 16385) d) AS dirty,
       (SELECT active_generation FROM lifecycle_policy_state WHERE singleton) AS active_generation,
       (SELECT min(refreshed_at) FROM trust_graph_snapshot) AS oldest_source,
       (SELECT max(refreshed_at) FROM trust_graph_snapshot) AS newest_source
FROM qualified_audience_publication p JOIN qualified_audience_moderation m USING (singleton);

WITH electorate AS (
    SELECT pubkey FROM trust_graph_snapshot g
    WHERE genuine_min_hops BETWEEN 0 AND 3
      AND pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
      AND NOT EXISTS (SELECT FROM spam_accounts sa WHERE sa.pubkey=g.pubkey)
)
SELECT count(*) FILTER (WHERE g.pubkey IS NULL) AS unexpected_voters,
       count(*) FILTER (WHERE v.pubkey IS NULL) AS missing_voters,
       count(v.pubkey) AS stored_voters
FROM electorate g FULL JOIN qualified_audience_voters v USING (pubkey);

WITH reference AS (
    SELECT e.followed_pubkey AS pubkey, count(*) AS n
    FROM follower_edges e JOIN qualified_audience_voters v ON v.pubkey=e.follower_pubkey
    GROUP BY e.followed_pubkey ORDER BY 1
)
SELECT count(*) FILTER (WHERE n IS DISTINCT FROM follower_count) AS divergent,
       count(*) FILTER (WHERE n IS DISTINCT FROM follower_count AND d.pubkey IS NULL) AS divergent_clean,
       count(n) AS positive_targets, sum(n) AS qualifying_edges, max(n) AS largest,
       sum(follower_count) AS stored_sum
FROM reference FULL JOIN qualified_audience_counts USING (pubkey)
LEFT JOIN qualified_audience_dirty_targets d USING (pubkey);
COMMIT;
