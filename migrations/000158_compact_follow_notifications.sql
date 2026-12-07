-- The history readers already use follower_gain_events. Only the identity of
-- a counted follow has to outlive that table's retention window for replay.
CREATE TABLE follow_notification_receipts (
    fingerprint bytea PRIMARY KEY CHECK (octet_length(fingerprint) = 32)
);

-- During a rolling upgrade or binary rollback, old workers still expect the
-- full INSERT's affected-row count to decide whether to increment unread.
-- Share the same unique claim with them, including the old counter-free rebuild.
CREATE FUNCTION claim_legacy_follow_notification() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO follow_notification_receipts (fingerprint)
    VALUES (sha256(convert_to(NEW.dedupe_key, 'UTF8')))
    ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER claim_legacy_follow_notification
BEFORE INSERT ON primal_notifications
FOR EACH ROW WHEN (NEW.type = 1)
EXECUTE FUNCTION claim_legacy_follow_notification();
