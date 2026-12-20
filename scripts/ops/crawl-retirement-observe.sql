\set ON_ERROR_STOP on
-- Run in a read-only role after separately approved migration 174. Protected
-- rows remain on the existing retention queue. Completion is reported by the
-- bounded crawl outcome counter when a scoped deletion commits.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '350ms';
WITH scoped AS MATERIALIZED (
    SELECT crawl_retire_reserved_at AS reserved_at,
           crawl_retire_spent_at AS spent_at,
           crawl_retire_attempts AS attempts,
           CASE WHEN crawl_retire_oversized THEN 'oversized'
                WHEN crawl_retire_spent_at IS NOT NULL THEN 'spent'
                ELSE 'pending' END AS state
    FROM replaceable_event_purge
    WHERE crawl_retire_wal_bytes IS NOT NULL
    ORDER BY crawl_retire_reserved_at, event_id LIMIT 33
)
SELECT state, count(*) AS observed, min(reserved_at) AS oldest,
       min(spent_at) AS oldest_attempt, max(attempts) AS max_attempts,
       (SELECT count(*) FROM scoped) = 33 AS cap_breach
FROM scoped GROUP BY state ORDER BY state;
ROLLBACK;
