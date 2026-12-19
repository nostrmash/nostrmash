-- Bounded, signed non-destructive evidence for an explicitly proposed generation.
-- The owner binding is provisioned by the authority operator after authentication.
ALTER TABLE lifecycle_policy_generations ADD UNIQUE (generation, digest);

CREATE TABLE lifecycle_evidence_owners (
    owner text PRIMARY KEY CHECK (owner IN ('creator','enforcement','financial','user_references')),
    public_key bytea NOT NULL CHECK (octet_length(public_key) = 32),
    pin_limit integer NOT NULL CHECK (pin_limit BETWEEN 0 AND 120000)
);

CREATE TABLE lifecycle_evidence_receipts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner text NOT NULL REFERENCES lifecycle_evidence_owners(owner),
    generation bigint NOT NULL,
    policy_digest text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    cutoff timestamptz NOT NULL,
    valid_until timestamptz NOT NULL CHECK (valid_until > cutoff),
    pin_count integer NOT NULL CHECK (pin_count BETWEEN 0 AND 120000),
    pin_digest bytea NOT NULL CHECK (octet_length(pin_digest) = 32),
    public_key bytea NOT NULL CHECK (octet_length(public_key) = 32),
    signature bytea NOT NULL CHECK (octet_length(signature) = 64),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (generation, policy_digest) REFERENCES lifecycle_policy_generations(generation, digest),
    UNIQUE (owner, generation, revision)
);

CREATE TABLE lifecycle_evidence_pins (
    receipt_id bigint NOT NULL REFERENCES lifecycle_evidence_receipts(id),
    event_key bytea NOT NULL CHECK (octet_length(event_key) = 32),
    PRIMARY KEY (receipt_id, event_key)
);

CREATE TRIGGER lifecycle_evidence_owner_binding BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_evidence_owners FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
CREATE TRIGGER lifecycle_evidence_receipt_owner BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_evidence_receipts FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
CREATE TRIGGER lifecycle_evidence_pin_owner BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_evidence_pins FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
