-- Preserve signed receipt metadata independently of the live pin set.
ALTER TABLE lifecycle_evidence_receipts
    ADD UNIQUE (owner, id), ADD COLUMN key_epoch bigint NOT NULL DEFAULT 1 CHECK (key_epoch > 0);
ALTER TABLE lifecycle_evidence_owners
    ADD COLUMN current_receipt_id bigint,
    ADD COLUMN revision_floor bigint NOT NULL DEFAULT 0 CHECK (revision_floor >= 0),
    ADD COLUMN key_epoch bigint NOT NULL DEFAULT 1 CHECK (key_epoch > 0),
    ADD COLUMN key_rotated_at timestamptz,
    ADD COLUMN previous_public_key bytea CHECK (octet_length(previous_public_key) = 32),
    ADD FOREIGN KEY (owner, current_receipt_id) REFERENCES lifecycle_evidence_receipts(owner, id);

CREATE TABLE lifecycle_evidence_current_pins (
    owner text NOT NULL REFERENCES lifecycle_evidence_owners(owner),
    event_key bytea NOT NULL CHECK (octet_length(event_key) = 32),
    PRIMARY KEY (owner, event_key)
);

-- Schema 180 was staged. Preserve any pre-existing rehearsal inventories
-- when qualifying an upgrade from that staged schema.
WITH current AS (
    SELECT DISTINCT ON (owner) owner, id,
           max(revision) OVER (PARTITION BY owner) AS high_water
    FROM lifecycle_evidence_receipts ORDER BY owner, generation DESC, revision DESC
)
UPDATE lifecycle_evidence_owners o SET current_receipt_id=c.id, revision_floor=c.high_water
FROM current c WHERE c.owner=o.owner;

INSERT INTO lifecycle_evidence_current_pins(owner,event_key)
SELECT o.owner,p.event_key FROM lifecycle_evidence_owners o
JOIN lifecycle_evidence_pins p ON p.receipt_id=o.current_receipt_id;

DROP TABLE lifecycle_evidence_pins;
CREATE VIEW lifecycle_evidence_pins AS
SELECT o.current_receipt_id AS receipt_id, p.event_key
FROM lifecycle_evidence_current_pins p JOIN lifecycle_evidence_owners o USING (owner);

WITH audit AS (
    SELECT id, row_number() OVER (PARTITION BY owner ORDER BY id DESC) AS position
    FROM lifecycle_evidence_receipts
)
DELETE FROM lifecycle_evidence_receipts r USING audit a
WHERE r.id=a.id AND a.position>16
  AND NOT EXISTS (SELECT FROM lifecycle_evidence_owners o WHERE o.current_receipt_id=r.id);

CREATE TRIGGER lifecycle_evidence_current_pin_owner BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON lifecycle_evidence_current_pins FOR EACH STATEMENT EXECUTE FUNCTION require_lifecycle_policy_owner();
