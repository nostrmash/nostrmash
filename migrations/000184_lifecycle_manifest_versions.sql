-- Accept current-state preview manifests while preserving the original
-- authority migration checksum and the Legacy-only active state.
LOCK TABLE lifecycle_policy_generations IN ACCESS EXCLUSIVE MODE NOWAIT;

DO $$
DECLARE
    previous_check name;
BEGIN
    SELECT conname INTO STRICT previous_check
    FROM pg_constraint
    WHERE conrelid = 'lifecycle_policy_generations'::regclass
      AND contype = 'c'
      AND pg_get_expr(conbin, conrelid) LIKE '%(effective_policy ->> ''version''::text) = ''1''::text%';

    EXECUTE format('ALTER TABLE lifecycle_policy_generations DROP CONSTRAINT %I', previous_check);
END $$;

ALTER TABLE lifecycle_policy_generations
    ADD CONSTRAINT lifecycle_manifest_supported_version CHECK (
        (effective_policy->'version' IN ('1'::jsonb, '2'::jsonb)) IS TRUE
    );
