\set ON_ERROR_STOP on
-- Run with psql -X -v target=<64 lowercase hex characters>.
-- Apply after the cooperative writer upgrade. One approved
-- target per invocation. Resume by rerunning that target. Confirm the result.
-- WAL shown below is cluster-wide and includes unrelated activity.
\timing on
SELECT pg_current_wal_insert_lsn() AS wal_start \gset
BEGIN;
SET LOCAL statement_timeout = '1s';
SELECT enroll_observed_follower_certificate(:'target') AS enrolled \gset
COMMIT;
\if :enrolled
BEGIN;
SET LOCAL lock_timeout = '75ms';
SET LOCAL statement_timeout = '5s';
SELECT certify_observed_follower_count(:'target', 42000) AS result;
SELECT c.pubkey, p.follower_count AS legacy_count, c.follower_count AS certified_indexed_count, c.certified_at
FROM observed_follower_certificates c
LEFT JOIN profile_public_stats p USING (pubkey)
WHERE c.pubkey=:'target';
COMMIT;
\else
\echo 'Enrollment capacity reached'
\endif
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'wal_start'::pg_lsn) AS cluster_wal_bytes;
