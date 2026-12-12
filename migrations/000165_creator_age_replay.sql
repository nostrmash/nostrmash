-- Record a change to an already saved value independently of routine checks.
ALTER TABLE creator_event_milestones ADD COLUMN corrected_at timestamptz;
ALTER TABLE creator_post_age_series ADD COLUMN corrected_at timestamptz;

CREATE FUNCTION creator_age_points_corrected(previous jsonb, incoming jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT EXISTS (
        SELECT 1
        FROM jsonb_array_elements(previous) p
        JOIN jsonb_array_elements(incoming) i ON (i->>'hour') = (p->>'hour')
        WHERE (p - 'covered') <> (i - 'covered')
    );
$$;

-- Only measured content with a reconstructable starting window is enrolled.
-- Keep replay through the 90-day comparison window plus the 30-day curve.
CREATE TABLE creator_age_replay_targets (
    event_id text PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
    replay_until bigint NOT NULL
);
CREATE INDEX idx_creator_age_replay_targets_expiry
    ON creator_age_replay_targets (replay_until, event_id);

-- Preserve the identity and value of a contribution, without its raw payload
-- or relay observations. A signed event can contribute to one measured target.
CREATE TABLE creator_age_archived_contributions (
    source_id text PRIMARY KEY,
    target_id text NOT NULL REFERENCES creator_age_replay_targets(event_id) ON DELETE CASCADE,
    source_author text NOT NULL,
    source_at bigint NOT NULL,
    first_seen_at timestamptz NOT NULL,
    metric smallint NOT NULL CHECK (metric BETWEEN 1 AND 4),
    sats bigint NOT NULL,
    revoked boolean NOT NULL
);
CREATE INDEX idx_creator_age_archived_contributions_target
    ON creator_age_archived_contributions (target_id, source_at);

-- A deletion outlives the deletion ledger's orphan purge when it matched an
-- archived contribution. Match the signer to the signed source, not a zap
-- request's payer or the referenced content author.
CREATE FUNCTION revoke_creator_age_contribution() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    deletion deletion_events;
BEGIN
    deletion := CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
    UPDATE creator_age_archived_contributions
    SET revoked = true
    WHERE source_id = deletion.target_event_id AND source_author = deletion.deleter_pubkey AND NOT revoked;
    RETURN NULL;
END;
$$;

CREATE TRIGGER revoke_creator_age_contribution
AFTER INSERT OR UPDATE OF target_event_id, deleter_pubkey OR DELETE ON deletion_events
FOR EACH ROW EXECUTE FUNCTION revoke_creator_age_contribution();

-- Called in the same transaction that expires the corresponding raw events.
-- The four arms are driven by source primary keys and only join enrolled
-- targets. A reprojected source replaces any earlier archived attribution.
CREATE FUNCTION preserve_creator_age_contributions(source_ids text[]) RETURNS void
LANGUAGE sql VOLATILE AS $$
    WITH sources AS MATERIALIZED (
        SELECT id, pubkey, kind, created_at, first_seen_at, compact_reply FROM events WHERE id = ANY(source_ids)
    ), contributions AS (
        SELECT s.id, c.target_event_id AS target_id, s.pubkey, s.created_at, s.first_seen_at, 1::smallint AS metric, 0::bigint AS sats
        FROM sources s JOIN reply_count_contributions c ON c.source_event_id = s.id
        WHERE s.kind = 1 AND NOT s.compact_reply
        UNION ALL
        SELECT s.id, r.target_event_id, s.pubkey, s.created_at, s.first_seen_at, 2, 0
        FROM sources s JOIN reaction_events r ON r.event_id = s.id
        WHERE s.kind = 7
        UNION ALL
        SELECT s.id, r.target_event_id, s.pubkey, s.created_at, s.first_seen_at, 3, 0
        FROM sources s JOIN repost_events r ON r.event_id = s.id
        WHERE s.kind = 6
        UNION ALL
        SELECT s.id, z.event_id, s.pubkey, s.created_at, s.first_seen_at, 4, z.amount_sats
        FROM sources s JOIN zap_receipts z ON z.zap_receipt_id = s.id
        WHERE s.kind = 9735
    ), eligible AS MATERIALIZED (
        SELECT c.*
        FROM contributions c
        JOIN creator_age_replay_targets r ON r.event_id = c.target_id
        JOIN events e ON e.id = r.event_id
        WHERE c.created_at >= e.created_at AND c.created_at < e.created_at + 30 * 86400
    ), remove_obsolete AS (
        DELETE FROM creator_age_archived_contributions a
        USING sources s
        WHERE a.source_id = s.id AND NOT a.revoked
          AND NOT EXISTS (SELECT 1 FROM eligible c WHERE c.id = s.id)
    )
    INSERT INTO creator_age_archived_contributions (source_id, target_id, source_author, source_at, first_seen_at, metric, sats, revoked)
    SELECT DISTINCT ON (c.id)
        c.id, c.target_id, c.pubkey, c.created_at, c.first_seen_at, c.metric, c.sats,
        EXISTS (
            SELECT 1 FROM deletion_events d
            WHERE d.target_event_id = c.id AND d.deleter_pubkey = c.pubkey
        )
    FROM eligible c
    ORDER BY c.id, c.target_id
    ON CONFLICT (source_id) DO UPDATE SET
        target_id = excluded.target_id, sats = excluded.sats,
        first_seen_at = least(creator_age_archived_contributions.first_seen_at, excluded.first_seen_at),
        revoked = creator_age_archived_contributions.revoked OR excluded.revoked;
$$;

-- The canonical live projections win over an archived source that has been
-- received and reprojected again. The exclusion also handles a changed parent.
CREATE FUNCTION creator_age_contributions(target text, published bigint, cutoff bigint)
RETURNS TABLE (source_at bigint, metric smallint, sats bigint)
LANGUAGE sql STABLE AS $$
    WITH live AS (
        SELECT e.id, e.pubkey, e.created_at, 1::smallint AS metric, 0::bigint AS sats
        FROM reply_count_contributions c JOIN events e ON e.id = c.source_event_id
        WHERE c.target_event_id = target AND e.created_at >= published AND e.created_at < cutoff AND NOT e.compact_reply
        UNION ALL
        SELECT r.event_id, r.reactor_pubkey, r.created_at, 2, 0
        FROM reaction_events r
        WHERE r.target_event_id = target AND r.created_at >= published AND r.created_at < cutoff
        UNION ALL
        SELECT r.event_id, r.reposter_pubkey, r.created_at, 3, 0
        FROM repost_events r
        WHERE r.target_event_id = target AND r.created_at >= published AND r.created_at < cutoff
        UNION ALL
        SELECT z.zap_receipt_id, e.pubkey, z.created_at, 4, z.amount_sats
        FROM zap_receipts z JOIN events e ON e.id = z.zap_receipt_id
        WHERE z.event_id = target AND z.created_at >= published AND z.created_at < cutoff
    )
    SELECT l.created_at, l.metric, l.sats
    FROM live l
    WHERE NOT EXISTS (
        SELECT 1 FROM deletion_events d WHERE d.target_event_id = l.id AND d.deleter_pubkey = l.pubkey
    )
      AND NOT EXISTS (
        SELECT 1 FROM creator_age_archived_contributions a WHERE a.source_id = l.id AND a.revoked
    )
    UNION ALL
    SELECT a.source_at, a.metric, a.sats
    FROM creator_age_archived_contributions a
    WHERE a.target_id = target AND a.source_at >= published AND a.source_at < cutoff AND NOT a.revoked
      AND NOT EXISTS (
        SELECT 1 FROM deletion_events d WHERE d.target_event_id = a.source_id AND d.deleter_pubkey = a.source_author
      )
      AND NOT CASE a.metric
        WHEN 1 THEN EXISTS (SELECT 1 FROM reply_count_contributions c WHERE c.source_event_id = a.source_id)
        WHEN 2 THEN EXISTS (SELECT 1 FROM reaction_events r WHERE r.event_id = a.source_id)
        WHEN 3 THEN EXISTS (SELECT 1 FROM repost_events r WHERE r.event_id = a.source_id)
        WHEN 4 THEN EXISTS (SELECT 1 FROM zap_receipts z WHERE z.zap_receipt_id = a.source_id)
      END;
$$;

-- Assign each source to its first exclusive cutoff in one pass. The callers
-- supply ascending, positive checkpoints, from 1 to 720 hours.
CREATE FUNCTION creator_age_totals(target text, published bigint, checkpoints integer[])
RETURNS TABLE (hour integer, replies bigint, reactions bigint, reposts bigint, zaps bigint, sats bigint)
LANGUAGE sql STABLE AS $$
    WITH buckets AS (
        SELECT width_bucket(c.source_at - published, cutoffs.seconds) + 1 AS ordinal,
               count(*) FILTER (WHERE c.metric = 1) AS replies,
               count(*) FILTER (WHERE c.metric = 2) AS reactions,
               count(*) FILTER (WHERE c.metric = 3) AS reposts,
               count(*) FILTER (WHERE c.metric = 4) AS zaps,
               coalesce(sum(c.sats), 0) AS sats
        FROM (SELECT ARRAY(SELECT h::bigint * 3600 FROM unnest(checkpoints) h) AS seconds) cutoffs
        CROSS JOIN LATERAL creator_age_contributions(target, published, published + cutoffs.seconds[cardinality(checkpoints)]) c
        GROUP BY 1
    )
    SELECT h.hour,
           coalesce(sum(b.replies) OVER curve, 0)::bigint,
           coalesce(sum(b.reactions) OVER curve, 0)::bigint,
           coalesce(sum(b.reposts) OVER curve, 0)::bigint,
           coalesce(sum(b.zaps) OVER curve, 0)::bigint,
           coalesce(sum(b.sats) OVER curve, 0)::bigint
    FROM unnest(checkpoints) WITH ORDINALITY AS h(hour, ordinal)
    LEFT JOIN buckets b ON b.ordinal = h.ordinal
    WINDOW curve AS (ORDER BY h.ordinal ROWS UNBOUNDED PRECEDING);
$$;

-- Close a bounded group after a final replay. Preserve the previously
-- recorded coverage flags and the last corrected count after pruning.
CREATE FUNCTION close_creator_age_replay(closed_at timestamptz, batch_size integer) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    target record;
BEGIN
    FOR target IN
        SELECT r.event_id, e.created_at
        FROM creator_age_replay_targets r JOIN events e ON e.id = r.event_id
        WHERE r.replay_until <= EXTRACT(EPOCH FROM closed_at)::bigint
        ORDER BY r.replay_until, r.event_id LIMIT batch_size
        FOR UPDATE OF r SKIP LOCKED
    LOOP
        UPDATE creator_event_milestones m
        SET captured_at = closed_at, corrected_at = closed_at, replies = t.replies, reactions = t.reactions,
            reposts = t.reposts, zaps = t.zaps, sats = t.sats
        FROM creator_age_totals(target.event_id, target.created_at, ARRAY[1, 24, 168]) t
        WHERE m.event_id = target.event_id AND m.hours = t.hour AND m.captured_at <= closed_at
          AND (m.replies, m.reactions, m.reposts, m.zaps, m.sats)
              IS DISTINCT FROM (t.replies, t.reactions, t.reposts, t.zaps, t.sats);

        WITH previous AS (
            SELECT s.points
            FROM creator_post_age_series s WHERE s.event_id = target.event_id
        ), horizons AS (
            SELECT (value->>'hour')::integer AS hour, (value->>'covered')::boolean AS covered
            FROM previous p CROSS JOIN LATERAL jsonb_array_elements(p.points)
        ), corrected AS (
            SELECT jsonb_agg(to_jsonb(t) || jsonb_build_object('covered', h.covered) ORDER BY h.hour) AS points
            FROM creator_age_totals(target.event_id, target.created_at, ARRAY(SELECT hour FROM horizons ORDER BY hour)) t
            JOIN horizons h ON h.hour = t.hour
        )
        UPDATE creator_post_age_series s SET captured_at = closed_at, corrected_at = closed_at, points = c.points
        FROM corrected c WHERE s.event_id = target.event_id AND s.captured_at <= closed_at
          AND c.points IS NOT NULL AND s.points <> c.points;

        DELETE FROM creator_age_replay_targets WHERE event_id = target.event_id;
    END LOOP;
END;
$$;
