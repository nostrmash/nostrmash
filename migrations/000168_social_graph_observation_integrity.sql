SET LOCAL lock_timeout = '2s';

-- Additive, nullable provenance. Existing gains are historical observations
-- with no exact event ID. This is intentionally not an FK: evidence must
-- survive normal superseded replaceable-event retention.
ALTER TABLE follower_gain_events ADD COLUMN IF NOT EXISTS source_event_id TEXT;
ALTER TABLE pending_profile_stats_recomputes
    ADD COLUMN IF NOT EXISTS requires_public_stats BOOLEAN NOT NULL DEFAULT false;

-- Use the same bounded lock stripes in normal and retention paths.
CREATE OR REPLACE FUNCTION profile_follower_lock_stripe(p_pubkey TEXT)
RETURNS INTEGER LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT hashtext(p_pubkey) & 1023
$$;

CREATE OR REPLACE FUNCTION relay_intel_remove_contact_projection(p_pubkey TEXT, p_event_id TEXT)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    v_affected TEXT[];
BEGIN
    SELECT ARRAY(
        SELECT fe.followed_pubkey
        FROM follower_edges fe
        WHERE fe.follower_pubkey = p_pubkey
          AND (
              fe.source_event_id = p_event_id
              OR NOT EXISTS (
                  SELECT 1 FROM contact_lists_latest c
                  WHERE c.pubkey = p_pubkey AND c.event_id <> p_event_id
              )
          )
        UNION SELECT p_pubkey
    ) INTO v_affected;

    -- The caller holds the author coordinate. Serialize audience writes
    -- with the regular contact-list projection and per-target repairs.
    PERFORM pg_advisory_xact_lock(15702, stripe)
    FROM (
        SELECT DISTINCT profile_follower_lock_stripe(pubkey) AS stripe
        FROM unnest(v_affected) pubkey ORDER BY stripe
    ) targets;

    DELETE FROM contact_lists_latest
    WHERE pubkey = p_pubkey AND event_id = p_event_id;

    DELETE FROM follower_edges
    WHERE follower_pubkey = p_pubkey
      AND (
          source_event_id = p_event_id
          OR NOT EXISTS (
              SELECT 1 FROM contact_lists_latest c WHERE c.pubkey = p_pubkey
          )
      );

    UPDATE profile_public_stats pps
       SET follower_count = (
               SELECT count(*) FROM follower_edges fe WHERE fe.followed_pubkey = pps.pubkey
           ),
           following_count = CASE
               WHEN pps.pubkey = p_pubkey THEN (
                   SELECT count(*) FROM follower_edges fe WHERE fe.follower_pubkey = pps.pubkey
               )
               ELSE pps.following_count
           END,
           updated_at = clock_timestamp()
     WHERE pps.pubkey = ANY(v_affected);

    -- The deleted source's votes depend upon the deployed audience policy.
    -- The worker already owns that policy and performs an absolute refresh.
    INSERT INTO pending_profile_stats_recomputes (pubkey, requires_public_stats)
    SELECT pubkey, true FROM unnest(v_affected) pubkey ORDER BY pubkey COLLATE "C"
    ON CONFLICT (pubkey) DO UPDATE SET
        requires_public_stats = true,
		    marked_at = GREATEST(clock_timestamp(), pending_profile_stats_recomputes.marked_at + interval '1 microsecond');
END;
$$;
