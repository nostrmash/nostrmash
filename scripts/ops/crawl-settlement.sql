\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='500ms';
SET LOCAL lock_timeout='125ms';
WITH slot AS MATERIALIZED (
 SELECT status,payload FROM jobs WHERE idempotency_key='contact_crawl_first_import:slot'
), own AS (
 SELECT status,payload FROM slot WHERE payload->>'permit_process'=:'nonce'
), custody AS MATERIALIZED (
 SELECT event_id,crawl_retire_wal_bytes FROM replaceable_event_purge
 WHERE crawl_retire_wal_bytes IS NOT NULL ORDER BY crawl_retire_reserved_at,event_id LIMIT 33
)
SELECT jsonb_build_object(
 'active',EXISTS(SELECT FROM slot WHERE status IN ('pending','running')) OR
          EXISTS(SELECT FROM contact_list_crawl WHERE lease_until>now()),
 'job',(SELECT status FROM own),
 'matched',EXISTS(SELECT FROM own WHERE payload->>'author'=:'author' AND status='succeeded'
    AND payload->>'lifecycle_digest'=s.active_digest AND payload->>'lifecycle_generation'='1'
    AND coalesce(payload->'refresh_grant'->>'predecessor_event_id','')=:'previous'
    AND (:'previous'='' OR payload->'refresh_grant'->>'candidate_event_id'=:'candidate')),
 'checkpoint',EXISTS(SELECT FROM own o JOIN contact_list_crawl q ON q.pubkey=o.payload->>'author'
    JOIN contact_lists_latest c ON c.pubkey=q.pubkey AND c.event_id=q.expansion_event_id
    WHERE q.found_list AND q.lease_token IS NULL AND q.expansion_event_id=o.payload->'event'->>'id'
      AND q.last_complete_at>=(o.payload->>'observed_at')::timestamptz),
 'custody',coalesce((SELECT crawl_retire_wal_bytes FROM custody WHERE event_id=:'previous'),0),
 'outstanding',(SELECT count(*) FROM custody),
 'held_bytes',coalesce((SELECT sum(crawl_retire_wal_bytes) FROM custody),0),
 'wal',pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint,
 'system',(SELECT system_identifier::text FROM pg_control_system()))
FROM lifecycle_policy_state s WHERE singleton AND active_generation=:'generation'::bigint AND active_digest=:'digest';
ROLLBACK;
