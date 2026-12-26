-- Coordinator-qualified writer only. Supply an approved JSON array of audited
-- mismatches and the exact reviewed lifecycle generation and digest.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL statement_timeout = '2500ms';
SET LOCAL lock_timeout = '150ms';

SELECT jsonb_array_length(:'mismatches'::jsonb) BETWEEN 1 AND 100 AS cohort_ok \gset
\if :cohort_ok
SELECT generation = :'generation'::bigint
    AND digest IS NOT DISTINCT FROM nullif(:'digest', '') AS authority_matches
FROM lifecycle_claim_canonical_write() \gset
\if :authority_matches
WITH cohort AS MATERIALIZED (
    SELECT DISTINCT r.pubkey, r.metadata_event_id, r.verification_updated_at, r.audited_at
    FROM jsonb_to_recordset(:'mismatches'::jsonb) AS r(
        pubkey text, metadata_event_id text, verification_updated_at timestamptz, audited_at timestamptz
    )
    WHERE r.pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
      AND r.metadata_event_id COLLATE "C" ~ '^[0-9a-f]{64}$'
      AND r.audited_at <= statement_timestamp()
), current_candidates AS MATERIALIZED (
    SELECT e.id, max(c.audited_at) AS audited_at
    FROM cohort c
    JOIN profiles_latest p USING (pubkey)
    JOIN events e ON e.id = p.metadata_event_id AND e.id = c.metadata_event_id AND e.kind = 0
    LEFT JOIN nip05_verifications v ON v.pubkey = c.pubkey
    LEFT JOIN relay_probe_identities i ON i.pubkey = c.pubkey
        AND (i.expires_at IS NULL OR i.expires_at > statement_timestamp())
    WHERE (btrim(coalesce(p.name, '')) <> '' OR btrim(coalesce(p.display_name, '')) <> '')
      AND i.pubkey IS NULL
      AND v.updated_at IS NOT DISTINCT FROM c.verification_updated_at
    GROUP BY e.id
), marked AS (
    INSERT INTO pending_meilisearch_syncs (event_id, kind, marked_at)
    SELECT id, 0, clock_timestamp() FROM current_candidates ORDER BY id
    ON CONFLICT (event_id) DO UPDATE SET marked_at = EXCLUDED.marked_at
    WHERE pending_meilisearch_syncs.marked_at <= (
        SELECT c.audited_at FROM current_candidates c WHERE c.id = EXCLUDED.event_id
    )
    RETURNING 1
)
SELECT (SELECT count(*) FROM current_candidates) AS still_eligible,
       (SELECT count(*) FROM marked) AS queued_or_remarked;
COMMIT;
\else
\echo 'The reviewed lifecycle authority is stale. No repair was applied.'
ROLLBACK;
\endif
\else
\echo 'Supply between 1 and 100 audited mismatches.'
ROLLBACK;
\endif
