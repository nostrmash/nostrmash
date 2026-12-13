\set ON_ERROR_STOP on
\if :{?after}
\else
    \set after ''
\endif
\if :{?enqueue}
\else
    \set enqueue false
\endif

-- Run one keyset page at a time. An empty/over-budget profile is reported
-- without treating the capped count as its actual audience.
\if :enqueue
    BEGIN;
\else
    BEGIN READ ONLY;
\endif
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';

WITH edge_window AS (
    SELECT followed_pubkey AS pubkey FROM follower_edges
    WHERE followed_pubkey > :'after'
    ORDER BY followed_pubkey, follower_pubkey LIMIT 25
), stats_window AS (
    SELECT pubkey FROM profile_public_stats
    WHERE pubkey > :'after' ORDER BY pubkey LIMIT 25
), candidates AS (
    SELECT pubkey FROM (
        SELECT pubkey FROM edge_window UNION SELECT pubkey FROM stats_window
    ) keys ORDER BY pubkey LIMIT 25
), measured AS (
    SELECT c.pubkey, p.follower_count AS stored_in, p.following_count AS stored_out,
           p.trusted_follower_count AS stored_trusted, incoming.n AS observed_in, outgoing.n AS observed_out
    FROM candidates c
    LEFT JOIN profile_public_stats p USING (pubkey)
    CROSS JOIN LATERAL (
        SELECT count(*) AS n FROM (
            SELECT 1 FROM follower_edges e WHERE e.followed_pubkey = c.pubkey LIMIT 10001
        ) bounded
    ) incoming
    CROSS JOIN LATERAL (
        SELECT count(*) AS n FROM (
            SELECT 1 FROM follower_edges e WHERE e.follower_pubkey = c.pubkey LIMIT 10001
        ) bounded
    ) outgoing
), classified AS (
    SELECT pubkey, stored_in, stored_out, stored_trusted,
           CASE WHEN observed_in <= 10000 THEN observed_in END AS observed_in,
           CASE WHEN observed_out <= 10000 THEN observed_out END AS observed_out,
           CASE
               WHEN observed_in > 10000 OR observed_out > 10000 THEN 'budget_exceeded'
               WHEN stored_in IS NULL THEN 'missing_header'
               WHEN stored_in <> observed_in OR stored_out <> observed_out
                    OR stored_trusted > observed_in THEN 'counter_mismatch'
               ELSE 'matched_observed'
           END AS result
    FROM measured
)
SELECT COALESCE(jsonb_agg(to_jsonb(classified) ORDER BY pubkey), '[]') AS repair_page
FROM classified
\gset

SELECT *
FROM jsonb_to_recordset(:'repair_page'::jsonb) AS r(
    pubkey text, stored_in bigint, stored_out bigint, stored_trusted bigint,
    observed_in bigint, observed_out bigint, result text
)
ORDER BY pubkey;
SELECT MAX(data->>'pubkey') AS next_after FROM jsonb_array_elements(:'repair_page'::jsonb) data;

\if :enqueue
    -- Limited to the inspected page. The worker takes target locks and
    -- recomputes from live authoritative edges before marking a value ready.
    INSERT INTO pending_profile_stats_recomputes (pubkey, requires_public_stats)
    SELECT data->>'pubkey', true
    FROM jsonb_array_elements(:'repair_page'::jsonb) data
    WHERE data->>'result' IN ('missing_header', 'counter_mismatch')
    ORDER BY data->>'pubkey'
    ON CONFLICT (pubkey) DO UPDATE SET requires_public_stats = true,
        marked_at = GREATEST(clock_timestamp(), pending_profile_stats_recomputes.marked_at + interval '1 microsecond')
    RETURNING pubkey AS queued;
\endif
COMMIT;
