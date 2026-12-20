\set ON_ERROR_STOP on
\if :{?prefer_small}
\else
\set prefer_small false
\endif
\if :{?prefer_retry}
\else
\set prefer_retry true
\endif
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '350ms';
SET LOCAL lock_timeout = '125ms';
SET LOCAL max_parallel_workers_per_gather = 0;
-- A backlog of misses must not starve new authors. Prefer due retries
-- on one turn in four, with either pool able to fill an otherwise empty
-- turn. The serving claim repeats the eligibility checks.
WITH due AS MATERIALIZED (
 SELECT pubkey, next_eligible_at, hop, last_error, updated_at FROM contact_list_crawl
 WHERE found_list IS NOT TRUE AND next_eligible_at<=now() AND coalesce(lease_until,'-infinity')<=now()
 ORDER BY next_eligible_at,hop,pubkey LIMIT 128
), page AS MATERIALIZED (
 SELECT pubkey,recent_activity_at,follower_count,note_count FROM profile_public_stats
 WHERE recent_activity_at IS NOT NULL AND recent_activity_at<=:'before_time'::bigint
   AND (recent_activity_at<:'before_time'::bigint OR pubkey>:'after_id')
 ORDER BY recent_activity_at DESC NULLS LAST,pubkey LIMIT 128
), candidates AS (
 SELECT pubkey,next_eligible_at,hop,NULL::bigint AS activity,0 AS priority FROM due
 -- A complete signed response refused by our own bounds does not
 -- indicate transport failure. Revisit at the ordinary miss cadence.
 WHERE last_error IS NULL OR last_error NOT IN
   ('signed contact list exceeds crawl byte budget','signed contact list exceeds crawl admission scope')
   OR updated_at<=now()-interval '24 hours'
 UNION ALL
 -- For new authors, prefer profiles with
 -- some observed inbound activity and a better measured chance of
 -- fitting the whole-list limits. Every fourth pick uses activity
 -- order only. This affects acquisition order, never graph authority.
 SELECT pubkey,NULL,NULL,recent_activity_at,
   CASE WHEN :'prefer_small'::boolean AND follower_count BETWEEN 1 AND 9
        THEN CASE WHEN note_count>0 THEN 0 ELSE 1 END ELSE 2 END
 FROM page p
 WHERE NOT EXISTS (SELECT FROM contact_list_crawl q WHERE q.pubkey=p.pubkey)
), choice AS (
 SELECT c.* FROM candidates c
 WHERE c.pubkey ~ '^[0-9a-f]{64}$'
 AND NOT EXISTS (SELECT FROM contact_lists_latest w WHERE w.pubkey=c.pubkey)
 AND NOT EXISTS (SELECT FROM events e WHERE e.pubkey=c.pubkey AND e.kind=3)
 AND NOT EXISTS (SELECT FROM replaceable_state w WHERE w.pubkey=c.pubkey AND w.kind=3 AND w.d_tag='')
 AND NOT EXISTS (SELECT FROM follower_edges e WHERE e.follower_pubkey=c.pubkey)
 AND NOT EXISTS (SELECT FROM spam_accounts b WHERE b.pubkey=c.pubkey)
 AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=c.pubkey AND a.state='blocked')
 ORDER BY ((next_eligible_at IS NOT NULL)=:'prefer_retry'::boolean) DESC,
          next_eligible_at NULLS LAST,hop,priority,activity DESC,c.pubkey LIMIT 1
)
SELECT jsonb_build_object('candidate',(SELECT jsonb_build_object('pubkey',pubkey) FROM choice),
 'next',CASE WHEN EXISTS(SELECT FROM choice WHERE activity IS NULL)
 THEN jsonb_build_object('at',:'before_time','id',:'after_id')
 ELSE coalesce((SELECT jsonb_build_object('at',activity,'id',pubkey) FROM choice),
 (SELECT jsonb_build_object('at',recent_activity_at,'id',pubkey) FROM page ORDER BY recent_activity_at,pubkey DESC LIMIT 1)) END)
FROM lifecycle_policy_state WHERE singleton AND active_generation=:'generation'::bigint AND active_digest=:'digest';
ROLLBACK;
