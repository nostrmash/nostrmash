-- Read-only queue exposure using the live sweeper's three-minute refresh gap
-- and five-minute claim lease. Saturation is a lower bound. Eligibility here
-- does not test advisory-lock availability or in-process deferrals.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;

WITH author AS MATERIALIZED (
    SELECT pubkey, marked_at, claimed_at
    FROM pending_author_analytics_recomputes
    ORDER BY marked_at, pubkey
    LIMIT 101
), profile AS MATERIALIZED (
    SELECT pubkey, marked_at, claimed_at, requires_public_stats
    FROM pending_profile_stats_recomputes
    ORDER BY marked_at, pubkey
    LIMIT 301
), exposure AS (
    SELECT 'author' AS queue, 101 AS sample_limit, a.marked_at,
           coalesce(a.claimed_at >= now() - interval '5 minutes', false) AS claimed,
           coalesce(a.claimed_at < now() - interval '5 minutes', false) AS expired_claim,
           fresh.present IS NOT NULL AS cooling
    FROM author AS a
    LEFT JOIN LATERAL (
        SELECT true AS present
        FROM author_engagement_stats AS s
        WHERE s.pubkey = a.pubkey AND s.updated_at >= now() - interval '3 minutes'
        LIMIT 1
    ) AS fresh ON true
    UNION ALL
    SELECT 'profile', 301, p.marked_at,
           coalesce(p.claimed_at >= now() - interval '5 minutes', false),
           coalesce(p.claimed_at < now() - interval '5 minutes', false),
           coalesce(NOT p.requires_public_stats AND s.projected_at >= now() - interval '3 minutes', false)
    FROM profile AS p
    LEFT JOIN profile_discovery_stats AS s USING (pubkey)
), cohorts AS (
    SELECT queue, marked_at, sample_limit, expired_claim,
           CASE WHEN claimed THEN 'claimed' WHEN cooling THEN 'cooling' ELSE 'eligible' END AS state
    FROM exposure
)
SELECT now() AS observed_at, expected.queue,
       count(cohorts.queue) AS sampled, coalesce(count(cohorts.queue) = max(sample_limit), false) AS saturated,
       count(*) FILTER (WHERE state = 'claimed') AS claimed,
       count(*) FILTER (WHERE state = 'cooling') AS cooling,
       count(*) FILTER (WHERE state = 'eligible') AS eligible,
       count(*) FILTER (WHERE expired_claim) AS expired_claims,
       greatest(0, extract(epoch FROM now() - min(marked_at)))::integer AS oldest_seconds,
       greatest(0, extract(epoch FROM now() - min(marked_at) FILTER (WHERE state = 'eligible')))::integer AS oldest_eligible_seconds
FROM (VALUES ('author'), ('profile')) AS expected(queue)
LEFT JOIN cohorts USING (queue)
GROUP BY expected.queue
ORDER BY expected.queue;

ROLLBACK;
