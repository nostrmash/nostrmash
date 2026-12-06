-- Read-only. Measure Registry visits near Manager attempts, not physical
-- handshakes. Use the dial counters for handshake counts.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '10s';

WITH active AS MATERIALIZED (
    SELECT url_key, capability, started_at, finished_at, status
    FROM relay_probe_attempts
    WHERE started_at >= transaction_timestamp() - interval '24 hours'
    ORDER BY started_at DESC
    LIMIT 10000
), paired AS (
    SELECT active.*, nearest.probed_at, nearest.connect_ok
    FROM active
    LEFT JOIN LATERAL (
        SELECT r.probed_at, r.connect_ok
        FROM relay_probe_observations r
        WHERE r.url_key = active.url_key
          AND r.probed_at BETWEEN active.started_at - interval '2 minutes'
                              AND active.started_at + interval '2 minutes'
        ORDER BY abs(extract(epoch FROM r.probed_at - active.started_at)), r.id DESC
        LIMIT 1
    ) nearest ON true
)
SELECT capability, count(*) AS budget_claims,
       count(*) FILTER (WHERE finished_at IS NOT NULL AND status <> 'expired') AS finished_checks,
       count(probed_at) AS near_registry_visit,
       count(*) FILTER (WHERE connect_ok) AS near_successful_registry_dial,
       count(*) FILTER (WHERE connect_ok = false) AS near_failed_registry_dial
FROM paired
GROUP BY capability
ORDER BY capability;

COMMIT;
