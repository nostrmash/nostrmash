SET LOCAL lock_timeout='2s';
-- One durable charge per dispatch, independent of receiver restarts. Rollback
-- leaves the cursor intact and requires a drained slot and disabled receiver.
ALTER TABLE contact_list_crawl_cursor
    ADD COLUMN dispatch_after timestamptz,
    ADD COLUMN mutation_after timestamptz,
    ADD COLUMN mutation_token uuid,
    ADD COLUMN retirement_after timestamptz,
    ADD COLUMN relay_starts timestamptz[] NOT NULL DEFAULT '{}'
        CHECK (cardinality(relay_starts) <= 240),
    ADD COLUMN graph_after text NOT NULL DEFAULT '';

-- Remember only the ordering key of a verified change deferred by pressure.
-- This hint prevents an older relay result from extending the refresh timer.
ALTER TABLE contact_list_crawl
    ADD COLUMN deferred_id text,
    ADD COLUMN deferred_created_at bigint,
    ADD COLUMN deferred_expires_at bigint;
