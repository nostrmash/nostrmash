SET LOCAL lock_timeout = '2s';

-- Populate on the next ordinary complete snapshot. Existing NULL rows
-- cannot attest genuine reachability prior to that refresh.
ALTER TABLE trust_graph_snapshot
    ADD COLUMN IF NOT EXISTS genuine_min_hops INTEGER;
