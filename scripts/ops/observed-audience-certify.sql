\set ON_ERROR_STOP on
-- Run with psql -X -v target=<64 lowercase hex characters>.
-- Apply after the cooperative writer upgrade. One approved
-- target per invocation. Resume by rerunning that target. Confirm the result.
BEGIN;
SET LOCAL statement_timeout = '1s';
SELECT enroll_observed_follower_certificate(:'target') AS enrolled \gset
COMMIT;
\if :enrolled
BEGIN;
SET LOCAL lock_timeout = '75ms';
SET LOCAL statement_timeout = '5s';
SELECT certify_observed_follower_count(:'target', 42000) AS result;
COMMIT;
\else
\echo 'Enrollment capacity reached'
\endif
