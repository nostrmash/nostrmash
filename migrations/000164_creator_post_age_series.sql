-- Each original note retains one compact cumulative series. Raw engagement
-- can age out independently; deleting the original note removes its series.
CREATE TABLE IF NOT EXISTS creator_post_age_series (
    event_id text PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
    captured_at timestamptz NOT NULL,
    last_hour smallint NOT NULL CHECK (
        last_hour BETWEEN 1 AND 720 AND (last_hour <= 48 OR last_hour % 24 = 0)
    ),
    points jsonb NOT NULL CHECK (jsonb_typeof(points) = 'array')
);
