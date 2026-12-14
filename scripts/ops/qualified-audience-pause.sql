\set ON_ERROR_STOP on
-- Run after the shadow publisher flag has been disabled and all of its
-- processes have stopped. Keep committed evidence for the next publication.
BEGIN;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '250ms';
DO $pause$
BEGIN
    IF NOT pg_try_advisory_xact_lock(15704, 1)
       OR NOT pg_try_advisory_xact_lock(15704, 2) THEN
        RAISE EXCEPTION 'qualification publisher or graph writers still hold the fence'
            USING ERRCODE = '55P03';
    END IF;
    UPDATE qualified_audience_publication
    SET phase='disabled', snapshot_at=NULL, expires_at=NULL, published_at=NULL, invalidated=true
    WHERE singleton;
END;
$pause$;
SELECT generation, phase, published_at
FROM qualified_audience_publication WHERE singleton;
COMMIT;
