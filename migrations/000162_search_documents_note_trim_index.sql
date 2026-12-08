-- The stale-body trim found its candidates by walking every note document
-- in primary-key order and reading each body. That is fast only while
-- search_documents is in memory. Once it was not, one batch ran past the
-- 15-minute retention statement timeout, was retried a minute later, and
-- held row locks that blocked the bridged-event purge for the whole run.
--
-- This index holds only the notes that still have a long body, in
-- freshness order, so one trim page reads the rows it is about to trim. A
-- trimmed row leaves the index. 280 is the smallest value accepted for
-- WORKER_RETENTION_SEARCH_DOCS_BODY_MAX_CHARS, and the trim query repeats
-- the same literal so the planner can always match this predicate.
--
-- Production builds this with CREATE INDEX CONCURRENTLY before this
-- migration ships; IF NOT EXISTS keeps redeploys idempotent. The migrate
-- runner wraps each file in a transaction, so CONCURRENTLY cannot live
-- here. Elsewhere the build locks search_documents against writes. The
-- cluster statement_timeout is 15s, and the migrate service may set a short
-- lock_timeout. Disable both for this transaction so the build is not
-- cancelled.

SET LOCAL statement_timeout = 0;
SET LOCAL lock_timeout = 0;

CREATE INDEX IF NOT EXISTS idx_search_documents_note_trim
    ON search_documents (freshness, entity_id)
    WHERE entity_type = 'note' AND length(body) > 280;

-- The trim keeps its page position here, like the orphan scans.
INSERT INTO retention_scan_cursor (target) VALUES ('search_documents_trim')
ON CONFLICT DO NOTHING;

-- Orphan pruning gets its own schedule so a failing trim cannot hold it
-- back. It is due at once: it has not run while the trim was failing.
INSERT INTO worker_maintenance_schedule (target, next_due_at)
VALUES ('search_documents_orphans', now())
ON CONFLICT DO NOTHING;
