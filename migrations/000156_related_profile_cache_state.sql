-- Publish the calculation limit and row count with the related profile edges.
-- Older edge sets without a state row are reusable when they fill the request.
CREATE TABLE IF NOT EXISTS related_profile_cache_state (
    focal_pubkey TEXT PRIMARY KEY,
    requested_limit INTEGER NOT NULL CHECK (requested_limit BETWEEN 1 AND 50),
    result_count INTEGER NOT NULL CHECK (result_count BETWEEN 0 AND requested_limit),
    computed_at TIMESTAMPTZ NOT NULL
);
