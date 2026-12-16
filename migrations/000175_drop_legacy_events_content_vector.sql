SET LOCAL lock_timeout = '2s';

-- The active search projections have their own vectors. Keep the signed event
-- and search document fields intact, and reject any unexpected DB dependency.
ALTER TABLE events DROP COLUMN content_tsv RESTRICT;
