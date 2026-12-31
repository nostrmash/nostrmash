SET LOCAL lock_timeout = '2s';

-- Older enqueue and relay-repair functions unqueue a re-promoted winner.
-- A reserved predecessor can win again after deletion. Its reservation is
-- still outstanding and its original CAS token must survive the transition.
-- Scoped settlement spends the reservation, deletes the verified source,
-- then removes the queue row in a separate statement of the same transaction.
CREATE FUNCTION preserve_crawl_reservation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.crawl_retire_spent_at IS NULL OR EXISTS (
        SELECT FROM events WHERE id = OLD.event_id
    ) THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END;
$$;

CREATE TRIGGER preserve_crawl_reservation
BEFORE DELETE ON replaceable_event_purge
FOR EACH ROW WHEN (OLD.crawl_retire_wal_bytes IS NOT NULL)
EXECUTE FUNCTION preserve_crawl_reservation();
