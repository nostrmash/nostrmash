\set ON_ERROR_STOP on
-- Sample the same metrics before a reviewed operation and after the normal
-- vacuum/reuse window. Read relation capacity independently of logical rows.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SELECT statement_timestamp() AS observed_at,
       pg_current_wal_insert_lsn() AS cluster_wal_position,
       pg_relation_size('public.events') AS heap_bytes,
       pg_indexes_size('public.events') AS index_bytes,
       pg_total_relation_size('public.events') AS total_relation_bytes,
       n_live_tup AS estimated_live_rows,
       n_dead_tup AS estimated_dead_rows,
       last_autovacuum,
       autovacuum_count
FROM pg_stat_user_tables WHERE relid='public.events'::regclass;
ROLLBACK;
