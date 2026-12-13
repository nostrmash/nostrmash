SET LOCAL lock_timeout = '2s';

-- Keep the prior signed non-following observation after replaceable raw
-- events expire. Older gain rows have unknown sequence bounds.
ALTER TABLE follower_gain_events
    ADD COLUMN prior_list_event_id TEXT,
    ADD COLUMN prior_list_created_at BIGINT;
