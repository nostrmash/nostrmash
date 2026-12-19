-- A producer reserves proof before creating its reference. The restrictive
-- foreign key serializes reference creation with canonical retirement.
ALTER TABLE lifecycle_policy_state ADD COLUMN reference_count integer NOT NULL DEFAULT 0
    CHECK (reference_count BETWEEN 0 AND 120000);
ALTER TABLE lifecycle_evidence_owners ADD COLUMN reference_count integer NOT NULL DEFAULT 0
    CHECK (reference_count >= 0 AND reference_count <= pin_limit);

CREATE TABLE lifecycle_reference_reservations (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner text NOT NULL REFERENCES lifecycle_evidence_owners(owner),
    reference_key bytea NOT NULL CHECK (octet_length(reference_key) = 32),
    event_id text NOT NULL REFERENCES events(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (owner, reference_key)
);
CREATE INDEX lifecycle_reference_reservations_event_id ON lifecycle_reference_reservations(event_id);
CREATE TRIGGER lifecycle_reference_reservations_owner BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_reference_reservations FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
