SET LOCAL lock_timeout='2s';
-- One durable charge per dispatch, independent of receiver restarts. Rollback
-- leaves the cursor intact and requires a drained slot and disabled receiver.
ALTER TABLE contact_list_crawl_cursor
    ADD COLUMN dispatch_after timestamptz,
    ADD COLUMN graph_after text NOT NULL DEFAULT '';
