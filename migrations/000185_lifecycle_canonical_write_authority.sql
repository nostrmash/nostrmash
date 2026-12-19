-- A zero frontier means canonical expiry has not closed any authored interval.
-- Only the lifecycle owner may move the frontier, after completing a
-- dependency-checked expiry scan. The constraint on active_generation still requires Legacy.
LOCK TABLE lifecycle_policy_state IN ACCESS EXCLUSIVE MODE NOWAIT;
ALTER TABLE lifecycle_policy_state
    ADD COLUMN canonical_closed_before bigint NOT NULL DEFAULT 0 CHECK (canonical_closed_before >= 0);

-- PostgreSQL requires UPDATE privilege to take a FOR SHARE row lock. Expose
-- a bounded lock and the exact active manifest without granting that privilege
-- on deployment state to a canonical writer. SQL-standard bodies bind these
-- relations at definition time even if a caller has writable schemas.
CREATE FUNCTION lifecycle_claim_canonical_write()
RETURNS TABLE(generation bigint, digest text, manifest jsonb, closed_before bigint)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
BEGIN ATOMIC
    WITH active AS MATERIALIZED (
        SELECT s.active_generation, s.active_digest, p.effective_policy, s.canonical_closed_before
        FROM lifecycle_policy_state s
        LEFT JOIN lifecycle_policy_generations p
          ON p.generation=s.active_generation AND p.digest=s.active_digest
        WHERE s.singleton FOR SHARE OF s
    )
    SELECT active_generation, active_digest, effective_policy, canonical_closed_before
    FROM active
    CROSS JOIN LATERAL (
        SELECT set_config('nostrmash.lifecycle_generation', active_generation::text, true),
               set_config('nostrmash.lifecycle_digest', coalesce(active_digest,''), true)
    ) binding;
END;

REVOKE ALL ON FUNCTION lifecycle_claim_canonical_write(), lifecycle_bind_active_writer(bigint,text) FROM PUBLIC;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname='nostrmash_runtime') THEN
        GRANT EXECUTE ON FUNCTION lifecycle_claim_canonical_write() TO nostrmash_runtime;
        REVOKE ALL ON FUNCTION lifecycle_bind_active_writer(bigint,text), require_active_lifecycle_writer() FROM nostrmash_runtime;
        REVOKE INSERT, UPDATE, DELETE ON lifecycle_policy_state, lifecycle_policy_generations,
            lifecycle_evidence_owners, lifecycle_evidence_receipts, lifecycle_evidence_pins,
            lifecycle_evidence_current_pins, lifecycle_reference_reservations FROM nostrmash_runtime;
        REVOKE ALL ON SEQUENCE lifecycle_evidence_receipts_id_seq, lifecycle_reference_reservations_id_seq FROM nostrmash_runtime;
    END IF;
END;
$$;
