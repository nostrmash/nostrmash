-- Profile reply scoring reads the newest replies to one pubkey, one page
-- at a time, ordered by (source_created_at, source_event_id, target_event_id).
-- idx_reply_contributions_target_pubkey_created can find that pubkey, but
-- the tie-break columns are not in it, so the planner sorts every in-window
-- reply before LIMIT. For a hot profile that sort exceeds the 15s statement
-- timeout on the first page.
--
-- This index matches that keyset, so one page is a short index range. It
-- covers the older (target_pubkey, source_created_at) index, which is dropped
-- so inserts do not maintain both. The build locks reply_count_contributions.
-- The cluster statement_timeout is 15s, and the migrate service may set a
-- short lock_timeout. Disable both for this transaction so the build is not
-- cancelled while it waits for and holds the lock.

SET LOCAL statement_timeout = 0;
SET LOCAL lock_timeout = 0;

CREATE INDEX IF NOT EXISTS idx_reply_contributions_target_page
    ON reply_count_contributions (
        target_pubkey,
        source_created_at DESC,
        source_event_id DESC,
        target_event_id DESC
    )
    INCLUDE (source_pubkey)
    WHERE target_pubkey IS NOT NULL;

DROP INDEX IF EXISTS idx_reply_contributions_target_pubkey_created;
