SET LOCAL lock_timeout = '2s';

-- Additive state only. The ingestor initializes resident accounting under
-- the cursor lock when the bounded scheduler first runs.
ALTER TABLE contact_list_crawl_cursor
    ADD COLUMN IF NOT EXISTS resident_count INTEGER,
    ADD COLUMN IF NOT EXISTS next_lane SMALLINT NOT NULL DEFAULT 0;

ALTER TABLE contact_list_crawl
    ADD COLUMN IF NOT EXISTS lease_token UUID,
    ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS expansion_event_id TEXT,
    ADD COLUMN IF NOT EXISTS expansion_after TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS expansion_done BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS expansion_max_hops INTEGER,
    ADD COLUMN IF NOT EXISTS last_complete_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS consecutive_failures SMALLINT NOT NULL DEFAULT 0;

ALTER TABLE contact_list_crawl_cursor
    ADD COLUMN IF NOT EXISTS expansion_scan_after TEXT NOT NULL DEFAULT '';

ALTER TABLE contact_list_crawl_cursor
    ADD COLUMN IF NOT EXISTS passive_seed_after TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS refresh_seed_after TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS next_key_seed_lane SMALLINT NOT NULL DEFAULT 0;
