\set ON_ERROR_STOP on
-- Pass the independently reviewed first_day in UTC. Report that exact date
-- even if a future-dated write now makes it ineligible for election.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SELECT :'first_day'::date AS cutoff, extract(epoch FROM :'first_day'::date::timestamptz)::bigint AS cutoff_epoch
\gset

SELECT :'cutoff'::date AS reviewed_cutoff,
       :'cutoff'::date = current_date + 1 AS election_window,
       historical_owns_totals() AS historical_active,
       active_generation, active_digest, canonical_closed_before
FROM lifecycle_policy_state WHERE singleton;

SELECT 'canonical' AS relation, EXISTS (SELECT FROM events WHERE created_at >= :'cutoff_epoch'::bigint) AS overlap
UNION ALL SELECT 'census', EXISTS (SELECT FROM kind_census_events WHERE created_at >= :'cutoff_epoch'::bigint)
UNION ALL SELECT 'client author', EXISTS (SELECT FROM client_author_daily WHERE day >= :'cutoff'::date)
UNION ALL SELECT 'client', EXISTS (SELECT FROM client_daily WHERE day >= :'cutoff'::date)
UNION ALL SELECT 'content flags', EXISTS (SELECT FROM content_flags_daily WHERE day >= :'cutoff'::date)
UNION ALL SELECT 'kind activity', EXISTS (SELECT FROM kind_activity_daily WHERE day >= :'cutoff'::date)
UNION ALL SELECT 'kind author', EXISTS (SELECT FROM kind_author_daily WHERE day >= :'cutoff'::date);

WITH compatibility(relation) AS (VALUES ('client_author_daily'), ('client_daily'), ('content_flags_daily'),
    ('kind_activity_daily'), ('kind_author_daily'))
SELECT p.rolname, p.rolcanlogin, p.rolsuper,
       (SELECT count(*) FROM pg_stat_activity a WHERE a.usesysid=p.oid) AS sessions,
       string_agg(c.relation, ',' ORDER BY c.relation) AS compatibility_writes
FROM pg_roles p JOIN compatibility c
    ON has_table_privilege(p.oid,'public.' || c.relation,'INSERT,UPDATE,DELETE,TRUNCATE')
WHERE p.rolcanlogin OR p.rolname IN ('nostrmash_runtime','nostrmash_history_runtime')
GROUP BY p.oid,p.rolname,p.rolcanlogin,p.rolsuper ORDER BY p.rolname;
ROLLBACK;
