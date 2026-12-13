-- Run only against an isolated current-schema snapshot after a successful
-- trust refresh. Pass one indexed public target as psql -v target=<key>.
-- Three hops matches the observed policy. No configuration is applied.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '1500ms';
SET LOCAL lock_timeout = '150ms';

WITH sample AS MATERIALIZED (
    SELECT follower_pubkey FROM follower_edges
    WHERE followed_pubkey = :'target' AND follower_pubkey <> :'target'
    ORDER BY follower_pubkey LIMIT 40001
), vote AS (
    SELECT ts.pubkey IS NOT NULL AS assessed_reachability,
           ts.min_hops <= 3 AS effective_hop_eligible,
           ts.genuine_min_hops <= 3 AS genuine_hop_eligible,
           sa.pubkey IS NOT NULL AS classified
    FROM sample e
    LEFT JOIN trust_graph_snapshot ts ON ts.pubkey = e.follower_pubkey
    LEFT JOIN spam_accounts sa ON sa.pubkey = e.follower_pubkey
), counts AS (
    SELECT count(*) AS sampled,
           count(*) FILTER (WHERE effective_hop_eligible AND NOT classified) AS legacy,
           count(*) FILTER (WHERE genuine_hop_eligible AND NOT classified) AS candidate,
           count(*) FILTER (WHERE effective_hop_eligible AND genuine_hop_eligible IS NOT TRUE AND NOT classified) AS floor_only,
           count(*) FILTER (WHERE classified) AS classified,
           count(*) FILTER (WHERE NOT assessed_reachability AND NOT classified) AS unassessed
    FROM vote
), ready AS (
    -- The field is nullable for synthetic-only sources and all pre-migration
    -- rows. Require genuine distance for every currently active seed.
    SELECT EXISTS (SELECT 1 FROM trust_seeds WHERE is_active)
       AND NOT EXISTS (
           SELECT 1 FROM trust_seeds s
           LEFT JOIN trust_graph_snapshot ts USING (pubkey)
           WHERE s.is_active AND ts.genuine_min_hops IS DISTINCT FROM 0
       ) AS has_reachability_baseline
)
SELECT sampled > 40000 AS over_budget, has_reachability_baseline,
       CASE WHEN sampled <= 40000 THEN legacy END AS legacy,
       CASE WHEN sampled <= 40000 AND has_reachability_baseline THEN candidate END AS candidate,
       CASE WHEN sampled <= 40000 AND has_reachability_baseline THEN floor_only END AS synthetic_support,
       classified AS sampled_classified, unassessed AS sampled_unassessed
FROM counts, ready;
ROLLBACK;
