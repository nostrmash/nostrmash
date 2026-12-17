-- Catalog-only companion to observe-continuous-ingest.py. Run with psql
-- -XAt -v ON_ERROR_STOP=1 and -v deployment=<commit> -v budget_digest=<sha256>.
-- Keep the output with the matched observer sample. Never use as lease input.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;

WITH relations AS MATERIALIZED (
    SELECT s.relid, s.schemaname AS schema, s.relname AS relation,
           pg_relation_filenode(s.relid) AS filenode,
           CASE
               WHEN s.relname = ANY(ARRAY['events', 'event_relays', 'deletion_events', 'deletion_addresses'])
                   THEN 'signed_or_observed'
               WHEN s.relname = ANY(ARRAY['replaceable_state','follower_edges','contact_lists_latest',
                   'relay_lists_latest','relay_list_memberships','profiles_latest','account_states','spam_accounts',
                   'profile_fields','profile_identities','nip05_verifications','trust_pubkeys_latest'])
                   THEN 'current_state'
               WHEN s.relname = ANY(ARRAY['follower_gain_events','follower_loss_events','primal_notifications',
                   'author_hourly_activity','author_activity_daily','kind_census_events','kind_author_daily',
                   'kind_activity_daily','client_daily','client_author_daily','creator_age_archived_contributions',
                   'relay_propagation_daily','relay_overlap_daily','analytics_relay_coverage'])
                   THEN 'historical'
               WHEN s.relname = ANY(ARRAY['jobs','applied_stat_deltas','replaceable_event_purge','ingest_checkpoints',
                   'pending_meilisearch_syncs','pending_author_analytics_recomputes','pending_profile_stats_recomputes',
                   'worker_maintenance_schedule','retention_scan_cursor','relay_intel_repairs','relay_registry'])
                   THEN 'operational_or_receipt'
               WHEN s.relname = ANY(ARRAY['event_tags','event_hashtags','event_urls','event_references','event_attributes',
                   'author_recent_events','author_feed_events','note_discovery_stats','trusted_note_discovery_candidates',
                   'trusted_profile_discovery_candidates','profile_public_stats','profile_discovery_stats',
                   'author_activity_windows','search_documents','trust_graph_snapshot'])
                   THEN 'projection'
               ELSE 'unclassified'
           END AS ownership,
           pg_table_size(s.relid) -
               CASE WHEN c.reltoastrelid = 0 THEN 0 ELSE pg_total_relation_size(c.reltoastrelid) END AS heap_bytes,
           CASE WHEN c.reltoastrelid = 0 THEN 0 ELSE pg_total_relation_size(c.reltoastrelid) END AS toast_bytes,
           pg_indexes_size(s.relid) AS index_bytes,
           s.n_tup_ins AS inserted, s.n_tup_upd AS updated, s.n_tup_del AS deleted,
           s.n_live_tup AS estimated_live, s.n_dead_tup AS estimated_dead, s.autovacuum_count,
           s.last_autovacuum
    FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid
    WHERE c.relkind IN ('r','m')
), indexes AS MATERIALIZED (
    SELECT indexrelid, relid, indexrelname AS name, pg_relation_filenode(indexrelid) AS filenode,
           pg_total_relation_size(indexrelid) AS bytes
    FROM pg_stat_user_indexes
)
SELECT jsonb_build_object(
    'deployment', :'deployment', 'budget_digest', :'budget_digest',
    'system_id', (pg_control_system()).system_identifier,
    'database_id', d.datid, 'stats_reset', d.stats_reset, 'observed_at', now(),
    'insert_lsn_bytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0'),
    'retained_wal_bytes', (SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),
    'database_bytes', pg_database_size(d.datid),
    'unattributed_database_bytes', pg_database_size(d.datid) - coalesce(
        (SELECT sum(heap_bytes + toast_bytes + index_bytes) FROM relations), 0),
    'ownership_bytes', (SELECT jsonb_object_agg(ownership, bytes) FROM (
        SELECT ownership, sum(heap_bytes + toast_bytes + index_bytes) AS bytes
        FROM relations GROUP BY ownership
    ) grouped),
    'relations', (SELECT jsonb_agg(to_jsonb(r) ORDER BY schema, relation) FROM relations r),
    'indexes', (SELECT jsonb_agg(to_jsonb(i) ORDER BY indexrelid) FROM indexes i)
)
FROM pg_stat_database d WHERE d.datname = current_database();
ROLLBACK;
