\set ON_ERROR_STOP on
-- Run on the primary, or a fresh read replica, using a read-only role.
-- Save these timing intervals before the normal terminal-job retention removes
-- their endpoints. Use stage metrics to distinguish scheduling from execution.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '200ms';
WITH recent AS MATERIALIZED (
    SELECT id, status, started_at, finished_at, input_follower_edges_count,
           score_rows_published, compute_job_id, promote_job_id
    FROM trust_runs
    ORDER BY id DESC
    LIMIT 7
)
SELECT r.id, r.status, r.started_at, r.input_follower_edges_count, r.score_rows_published,
       c.status AS compute_job_status, p.status AS promote_job_status,
       extract(epoch FROM r.finished_at - r.started_at) AS stored_run_seconds,
       CASE WHEN c.status = 'succeeded' AND p.status = 'succeeded'
            THEN extract(epoch FROM p.finished_at - c.created_at) END AS compute_enqueue_to_recount_job_seconds,
       CASE WHEN p.status = 'succeeded'
            THEN extract(epoch FROM p.finished_at - r.started_at) END AS run_start_to_recount_job_seconds
FROM recent r
LEFT JOIN jobs c ON c.id = r.compute_job_id
LEFT JOIN jobs p ON p.id = r.promote_job_id
ORDER BY r.id;
ROLLBACK;
