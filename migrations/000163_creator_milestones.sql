-- Fixed-age measurements outlive raw engagement retention. The event stays
-- the source of ownership and deleting it also removes its checkpoints.
CREATE TABLE IF NOT EXISTS creator_event_milestones (
    event_id text NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    hours smallint NOT NULL CHECK (hours IN (1, 24, 168)),
    covered boolean NOT NULL,
    captured_at timestamptz NOT NULL,
    replies bigint NOT NULL,
    reactions bigint NOT NULL,
    reposts bigint NOT NULL,
    zaps bigint NOT NULL,
    sats bigint NOT NULL,
    PRIMARY KEY (event_id, hours)
);
