-- Supply profiles as a JSON array containing at most 100 reviewed pubkeys.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '2500ms';
SET LOCAL lock_timeout = '150ms';

SELECT jsonb_array_length(:'profiles'::jsonb) BETWEEN 1 AND 100 AS cohort_ok \gset
\if :cohort_ok
WITH cohort AS MATERIALIZED (
    SELECT DISTINCT pubkey FROM jsonb_array_elements_text(:'profiles'::jsonb) AS input(pubkey)
    WHERE pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
)
SELECT c.pubkey, p.metadata_event_id, p.nip05,
       COALESCE(e.kind = 0 AND
           (btrim(coalesce(p.name, '')) <> '' OR btrim(coalesce(p.display_name, '')) <> '')
           AND i.pubkey IS NULL, false) AS indexable,
       COALESCE(v.nip05 = lower(btrim(p.nip05)) AND v.status = 'verified', false) AS nip05_verified,
       v.updated_at AS verification_updated_at,
       q.marked_at, q.claim_until, transaction_timestamp() AS audited_at
FROM cohort c
LEFT JOIN profiles_latest p USING (pubkey)
LEFT JOIN events e ON e.id = p.metadata_event_id
LEFT JOIN relay_probe_identities i ON i.pubkey = c.pubkey
    AND (i.expires_at IS NULL OR i.expires_at > transaction_timestamp())
LEFT JOIN nip05_verifications v ON v.pubkey = c.pubkey
LEFT JOIN pending_meilisearch_syncs q ON q.event_id = p.metadata_event_id
ORDER BY c.pubkey;
\else
\echo 'Supply between 1 and 100 audited profiles.'
\endif
ROLLBACK;
