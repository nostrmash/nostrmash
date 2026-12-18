-- Catalog-only permanent-state and churn observation. Use one read-only
-- connection and match stats reset, epoch, release and observer identity.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '1500ms';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;

SELECT date_trunc('second', statement_timestamp()) AS observed_at,
       stats_reset, pg_postmaster_start_time() AS database_started_at
FROM pg_stat_database WHERE datname=current_database();

SELECT relname AS relation,
       n_live_tup AS estimated_live, n_dead_tup AS estimated_dead,
       n_tup_ins AS inserts, n_tup_upd AS updates, n_tup_del AS deletes,
       pg_table_size(relid) AS table_bytes, pg_indexes_size(relid) AS index_bytes,
       pg_total_relation_size(relid) AS total_bytes
FROM pg_stat_user_tables
WHERE relname IN ('profiles_latest', 'replaceable_state', 'contact_lists_latest',
                  'relay_lists_latest', 'follower_edges', 'follower_gain_events',
                  'creator_age_archived_contributions', 'creator_age_replay_targets',
                  'applied_stat_deltas', 'kind_author_daily', 'client_author_daily',
                  'author_hourly_activity', 'event_references', 'deletion_events')
ORDER BY relname;
COMMIT;
