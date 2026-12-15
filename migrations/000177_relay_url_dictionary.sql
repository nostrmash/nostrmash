-- Candidate migration. Quiesce legacy writers and reserve both layouts,
-- index build space and WAL before activation on any populated database.
ALTER TABLE event_relays RENAME TO event_relays_legacy;

CREATE TABLE event_relay_urls (
    relay_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    relay_url text NOT NULL UNIQUE
);

CREATE TABLE event_relay_sightings (
    event_id text NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    relay_id integer NOT NULL REFERENCES event_relay_urls(relay_id),
    seen_at timestamptz NOT NULL DEFAULT now(),
    pubkey text NOT NULL,
    is_first_seen boolean NOT NULL,
    PRIMARY KEY (event_id, relay_id)
) WITH (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 5000,
    autovacuum_analyze_scale_factor = 0,
    autovacuum_analyze_threshold = 5000,
    autovacuum_vacuum_cost_delay = 2,
    autovacuum_vacuum_cost_limit = 2000
);

INSERT INTO event_relay_urls (relay_url)
SELECT DISTINCT relay_url FROM event_relays_legacy ORDER BY relay_url;

INSERT INTO event_relay_sightings (event_id, relay_id, seen_at, pubkey, is_first_seen)
SELECT r.event_id, u.relay_id, r.seen_at, r.pubkey, r.is_first_seen
FROM event_relays_legacy r JOIN event_relay_urls u ON u.relay_url = r.relay_url;

CREATE INDEX idx_relay_sightings_seen_at_covering ON event_relay_sightings (seen_at) INCLUDE (pubkey, relay_id);
CREATE INDEX idx_relay_sightings_relay_seen_at ON event_relay_sightings (relay_id, seen_at) INCLUDE (pubkey);
CREATE INDEX idx_relay_sightings_author_relay_event ON event_relay_sightings (pubkey, relay_id, event_id);
CREATE INDEX idx_relay_sightings_nonfirst_expiry ON event_relay_sightings (seen_at, event_id, relay_id) WHERE NOT is_first_seen;

DROP TABLE event_relays_legacy;

-- Keep the existing logical read shape for clients and scripts.
CREATE VIEW event_relays AS
SELECT r.event_id, u.relay_url, r.seen_at, r.pubkey, r.is_first_seen
FROM event_relay_sightings r JOIN event_relay_urls u USING (relay_id);

CREATE FUNCTION observe_event_relay(observed_event text, observed_url text,
                                   observed_at timestamptz, observed_author text)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    url_id integer;
    old_seen_at timestamptz;
    old_author text;
    first_sighting boolean;
BEGIN
    -- Keep event-level writes in the same lock order as canonical upsert
    -- and parent deletion. A no-op changes neither the marker nor its peers.
    PERFORM 1 FROM events WHERE id = observed_event FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'event relay requires a canonical event' USING ERRCODE = '23503';
    END IF;

    SELECT relay_id INTO url_id FROM event_relay_urls WHERE relay_url = observed_url;
    IF NOT FOUND THEN
        INSERT INTO event_relay_urls (relay_url) VALUES (observed_url)
        ON CONFLICT (relay_url) DO NOTHING RETURNING relay_id INTO url_id;
        IF NOT FOUND THEN
            SELECT relay_id INTO STRICT url_id FROM event_relay_urls WHERE relay_url = observed_url;
        END IF;
    END IF;

    SELECT seen_at, pubkey INTO old_seen_at, old_author FROM event_relay_sightings
    WHERE event_id = observed_event AND relay_id = url_id FOR UPDATE;
    IF FOUND THEN
        observed_at := LEAST(old_seen_at, observed_at);
        IF observed_at = old_seen_at AND observed_author = old_author THEN
            RETURN true;
        END IF;
    END IF;

    SELECT NOT EXISTS (
        SELECT 1 FROM event_relay_sightings r JOIN event_relay_urls u USING (relay_id)
        WHERE r.event_id = observed_event AND r.relay_id <> url_id
          AND (r.seen_at, u.relay_url) < (observed_at, observed_url)
    ) INTO first_sighting;

    INSERT INTO event_relay_sightings (event_id, relay_id, seen_at, pubkey, is_first_seen)
    VALUES (observed_event, url_id, observed_at, observed_author, first_sighting)
    ON CONFLICT (event_id, relay_id) DO UPDATE
    SET seen_at = EXCLUDED.seen_at, pubkey = EXCLUDED.pubkey, is_first_seen = EXCLUDED.is_first_seen;

    IF first_sighting THEN
        UPDATE event_relay_sightings SET is_first_seen = false
        WHERE event_id = observed_event AND relay_id <> url_id AND is_first_seen;
    END IF;
    RETURN true;
END
$$;

-- Simple INSERT clients keep working. Old binaries using ON CONFLICT against
-- the text key must be stopped before migrating.
CREATE FUNCTION insert_event_relay_view()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM observe_event_relay(NEW.event_id, NEW.relay_url, coalesce(NEW.seen_at, now()), NEW.pubkey);
    RETURN NEW;
END
$$;

CREATE TRIGGER insert_event_relay_view
INSTEAD OF INSERT ON event_relays FOR EACH ROW EXECUTE FUNCTION insert_event_relay_view();
