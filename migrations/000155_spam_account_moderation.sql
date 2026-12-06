SET LOCAL lock_timeout = '2s';

CREATE TABLE spam_accounts (
    pubkey text PRIMARY KEY CHECK (pubkey ~ '^[0-9a-f]{64}$')
);

-- This constant default is metadata-only on the production PostgreSQL version.
ALTER TABLE events ADD COLUMN compact_reply boolean NOT NULL DEFAULT false;
DROP TRIGGER trg_search_document_note_sync ON events;
CREATE TRIGGER trg_search_document_note_sync AFTER INSERT OR UPDATE ON events
    FOR EACH ROW WHEN (NOT NEW.compact_reply) EXECUTE FUNCTION sync_search_document_note();

-- Thirty UTC day buckets per account. Each holds a count of received
-- observations and at most three short examples, even during a flood.
CREATE TABLE spam_reply_daily (
    pubkey text NOT NULL,
    slot smallint NOT NULL CHECK (slot BETWEEN 0 AND 29),
    day date NOT NULL,
    observations bigint NOT NULL,
    samples jsonb NOT NULL,
    PRIMARY KEY (pubkey, slot)
);

CREATE TABLE spam_rank_changes (pubkey text PRIMARY KEY);
CREATE TABLE spam_rank_refresh (
    target_type text NOT NULL,
    target_id text NOT NULL,
    retry_at timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (target_type,target_id)
);
CREATE INDEX spam_rank_refresh_ready ON spam_rank_refresh(retry_at,target_type,target_id);
CREATE FUNCTION enqueue_spam_rank_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO spam_rank_changes VALUES (COALESCE(NEW.pubkey,OLD.pubkey))
        ON CONFLICT (pubkey) DO UPDATE SET pubkey=EXCLUDED.pubkey;
    RETURN NULL;
END $$;
CREATE TRIGGER spam_rank_change AFTER INSERT OR DELETE ON spam_accounts
    FOR EACH ROW EXECUTE FUNCTION enqueue_spam_rank_change();

DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname='nostrmash_runtime') THEN
        REVOKE ALL ON spam_accounts FROM nostrmash_runtime;
        GRANT SELECT ON spam_accounts TO nostrmash_runtime;
    END IF;
END $$;
