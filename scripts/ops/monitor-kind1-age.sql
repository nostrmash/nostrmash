\set ON_ERROR_STOP on
-- No sign-in change is needed. The existing DBA launcher drops to the
-- read-only audit role before reading anything. This report has no event IDs.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='1500ms';
SET LOCAL lock_timeout='125ms';
SET LOCAL max_parallel_workers_per_gather=0;
SET LOCAL temp_file_limit=0;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL search_path=pg_catalog,public;
SET LOCAL ROLE :"audit_role";
WITH boundary AS (
 SELECT statement_timestamp() AS t,statement_timestamp()-interval '90 days' AS cutoff
), page AS MATERIALIZED (
 SELECT first_seen_at,created_at FROM events WHERE kind=1 ORDER BY first_seen_at,id LIMIT 128
), authority AS (
 SELECT active_generation,active_digest,canonical_closed_before
 FROM lifecycle_policy_state s JOIN lifecycle_policy_generations g
 ON g.generation=s.active_generation AND g.digest=s.active_digest
 WHERE s.singleton AND s.active_generation=1 AND s.active_digest=:'digest'
 AND g.effective_policy->>'preset'='balanced'
 AND g.effective_policy#>>'{retention,canonical_background,days}'='90'
 AND g.effective_policy#>>'{retention,canonical_background,mode}'='finite'
)
SELECT json_build_object('observed_at',t,'coverage','partial','generation',active_generation,
 'frontier',canonical_closed_before,'scanned',(SELECT count(*) FROM page),
 'old_both_clocks',(SELECT count(*) FROM page WHERE first_seen_at<boundary.cutoff AND created_at<extract(epoch FROM boundary.cutoff)),
 'earliest_in_page_exclusive',(SELECT min(greatest(first_seen_at,to_timestamp(created_at)))+interval '90 days' FROM page),
 'historical',EXISTS(SELECT FROM historical_effect_scope WHERE authority_from<=current_date AND NOT prune_sealed),
 'current_receipts',(SELECT count(*) FROM lifecycle_evidence_owners o JOIN lifecycle_evidence_receipts r
   ON r.id=o.current_receipt_id AND r.owner=o.owner WHERE r.generation=active_generation AND r.policy_digest=active_digest
   AND r.public_key=o.public_key AND r.key_epoch=o.key_epoch AND r.revision=o.revision_floor
   AND r.cutoff>=boundary.cutoff AND r.valid_until>t+interval '2 seconds'))
FROM authority CROSS JOIN boundary;
ROLLBACK;
