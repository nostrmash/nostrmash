SET LOCAL lock_timeout = '2s';

-- Deferred crawl retirement outlives the refresh job. Reserve and settle it
-- on the existing superseded-event queue, without backfilling ordinary rows.
ALTER TABLE replaceable_event_purge
    ADD COLUMN IF NOT EXISTS crawl_retire_wal_bytes bigint,
    ADD COLUMN IF NOT EXISTS crawl_retire_reserved_at timestamptz,
    ADD COLUMN IF NOT EXISTS crawl_retire_spent_at timestamptz,
    ADD COLUMN IF NOT EXISTS crawl_retire_attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS crawl_retire_oversized boolean NOT NULL DEFAULT false;

CREATE INDEX idx_replaceable_event_purge_scoped_crawl
    ON replaceable_event_purge (crawl_retire_reserved_at, event_id)
    WHERE crawl_retire_wal_bytes IS NOT NULL;

ALTER TABLE replaceable_event_purge
    ADD CONSTRAINT replaceable_event_purge_crawl_retirement_budget_check
    CHECK (
        (crawl_retire_wal_bytes IS NULL AND crawl_retire_reserved_at IS NULL
         AND crawl_retire_spent_at IS NULL AND crawl_retire_attempts = 0 AND NOT crawl_retire_oversized)
        OR (crawl_retire_wal_bytes IS NOT NULL AND crawl_retire_wal_bytes > 0 AND crawl_retire_reserved_at IS NOT NULL
            AND ((crawl_retire_attempts = 0 AND crawl_retire_spent_at IS NULL AND NOT crawl_retire_oversized)
                 OR (crawl_retire_attempts > 0 AND crawl_retire_spent_at IS NOT NULL)))
    ) NOT VALID;
