\set ON_ERROR_STOP on
-- Read-only preflight for one scoped refresh. The caller supplies the last
-- examined key (or max bigint and an empty ID), the exact serving authority,
-- and the recently attempted author IDs as a JSON array from its ledger.
-- Persist the examined cursor and selected author before opening a relay.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '350ms';
SET LOCAL lock_timeout = '125ms';
SET LOCAL max_parallel_workers_per_gather = 0;
WITH current_authority AS MATERIALIZED (
    SELECT 1 FROM lifecycle_policy_state WHERE singleton
      AND active_generation=:'generation'::bigint AND active_digest=:'digest'
      AND jsonb_array_length(:'recent'::jsonb) <= 60
), previous AS MATERIALIZED (
    SELECT value AS author FROM jsonb_array_elements_text(:'recent'::jsonb) LIMIT 60
), page AS MATERIALIZED (
    SELECT c.pubkey,c.event_id,c.created_at
    FROM contact_lists_latest c
    WHERE c.created_at <= floor(extract(epoch FROM statement_timestamp()-interval '48 hours'))::bigint
      AND (c.created_at,c.event_id)<(:'after_created'::bigint,:'after_id')
    ORDER BY c.created_at DESC,c.event_id DESC LIMIT 128
), eligible AS MATERIALIZED (
    SELECT c.pubkey,c.event_id,c.created_at,e.raw_json,edges.count AS predecessor_edges
    FROM page c
    JOIN replaceable_state w ON w.kind=3 AND w.d_tag='' AND w.pubkey=c.pubkey
      AND w.event_id=c.event_id AND w.created_at=c.created_at
    JOIN events e ON e.id=c.event_id AND e.kind=3 AND e.pubkey=c.pubkey AND e.created_at=c.created_at
    CROSS JOIN LATERAL (
        SELECT count(*) AS count,bool_and(g.source_event_id=c.event_id AND g.contact_list_created_at=c.created_at) AS aligned
        FROM (SELECT source_event_id,contact_list_created_at FROM follower_edges WHERE follower_pubkey=c.pubkey LIMIT 65) g
    ) edges
    WHERE pg_column_size(e.raw_json)<=24576 AND octet_length(e.raw_json::text)<=24576
      AND e.sig ~ '^[0-9a-f]{128}$' AND edges.count BETWEEN 1 AND 63 AND edges.aligned
      AND NOT EXISTS (SELECT FROM event_attributes a WHERE a.event_id=e.id AND a.expires_at IS NOT NULL)
      AND NOT EXISTS (SELECT FROM previous p WHERE p.author=c.pubkey)
      AND NOT EXISTS (SELECT FROM spam_accounts b WHERE b.pubkey=c.pubkey)
      AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=c.pubkey AND a.state='blocked')
      AND NOT EXISTS (SELECT FROM contact_list_crawl q WHERE q.pubkey=c.pubkey
                      AND (q.next_eligible_at>statement_timestamp() OR q.lease_until>statement_timestamp()))
    ORDER BY c.created_at DESC,c.event_id DESC LIMIT 1
)
SELECT jsonb_build_object(
    'candidate', (SELECT to_jsonb(e) FROM eligible e),
    'next', coalesce(
        (SELECT jsonb_build_object('created_at',created_at,'event_id',event_id) FROM eligible),
        (SELECT jsonb_build_object('created_at',created_at,'event_id',event_id) FROM page
         ORDER BY created_at,event_id LIMIT 1)
    ),
    'examined_bound', (SELECT count(*) FROM page)
)
FROM current_authority;
ROLLBACK;
