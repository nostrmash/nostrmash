ALTER TABLE pending_meilisearch_syncs
    ADD COLUMN claim_token TEXT,
    ADD COLUMN claim_until TIMESTAMPTZ,
    ADD COLUMN remarked BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX idx_pending_meilisearch_syncs_claim
    ON pending_meilisearch_syncs (claim_token) WHERE claim_token IS NOT NULL;

-- All queue writers update marked_at, including older binaries during rollout.
CREATE FUNCTION mark_leased_meilisearch_sync_dirty() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.remarked := true;
    RETURN NEW;
END;
$$;

CREATE TRIGGER mark_leased_meilisearch_sync_dirty
    BEFORE UPDATE OF marked_at ON pending_meilisearch_syncs
    FOR EACH ROW WHEN (NEW.claim_token IS NOT NULL)
    EXECUTE FUNCTION mark_leased_meilisearch_sync_dirty();
