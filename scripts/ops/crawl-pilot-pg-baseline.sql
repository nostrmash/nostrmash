-- Sample from an authorized monitoring session on PG18. Capture UTC and
-- reset timestamps with each reading. Compute rates only between matching
-- reset epochs, and discard samples where counters go backward.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '1500ms';
SET LOCAL lock_timeout = '150ms';

SELECT now() AS observed_at, stats_reset, wal_records, wal_fpi, wal_bytes,
       wal_buffers_full
FROM pg_stat_wal;

SELECT datname, stats_reset, xact_commit, xact_rollback, blks_read, blks_hit,
       blk_read_time, blk_write_time, deadlocks, temp_bytes
FROM pg_stat_database
WHERE datname = current_database();

SELECT archived_count, failed_count, last_archived_time, last_failed_time, stats_reset
FROM pg_stat_archiver;
SELECT num_timed, num_requested, num_done, write_time, sync_time, buffers_written,
       stats_reset
FROM pg_stat_checkpointer;
ROLLBACK;
