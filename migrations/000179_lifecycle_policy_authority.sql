-- Record reviewed proposals separately from the policy enforced by serving roles.
-- Legacy is the only supported active generation while writer coverage is phased in.
CREATE TABLE lifecycle_policy_generations (
    generation bigint PRIMARY KEY CHECK (generation > 0),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    effective_policy jsonb NOT NULL CHECK (jsonb_typeof(effective_policy) = 'object'),
    prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    prepared_by name NOT NULL DEFAULT current_user,
    previous_generation bigint REFERENCES lifecycle_policy_generations(generation),
    CHECK (previous_generation IS NULL OR previous_generation < generation),
    CHECK (octet_length(effective_policy::text) <= 65536),
    CHECK ((effective_policy->>'generation' = generation::text) IS TRUE),
    CHECK ((effective_policy->>'digest' = digest) IS TRUE),
    CHECK ((effective_policy->>'version' = '1') IS TRUE),
    CHECK ((effective_policy->>'application' = 'preview') IS TRUE)
);

CREATE TABLE lifecycle_policy_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    active_generation bigint NOT NULL DEFAULT 0,
    proposed_generation bigint REFERENCES lifecycle_policy_generations(generation),
    CONSTRAINT lifecycle_active_legacy_only CHECK (active_generation = 0)
);
INSERT INTO lifecycle_policy_state DEFAULT VALUES;

-- Default serving-role grants may cover new tables. A statement trigger keeps
-- the operator boundary even when those broad grants are reapplied.
CREATE FUNCTION require_lifecycle_policy_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_class WHERE oid = TG_RELID
          AND pg_catalog.pg_has_role(current_user, relowner, 'USAGE')
    ) THEN
        RAISE EXCEPTION 'lifecycle policy changes require the table owner' USING ERRCODE = '42501';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER lifecycle_generation_owner BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_policy_generations FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
CREATE TRIGGER lifecycle_state_owner BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_policy_state FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
