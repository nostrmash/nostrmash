SET LOCAL lock_timeout = '2s';

-- Qualification is a rebuildable projection. Durable metadata, pinned voters,
-- and dirty targets let a replacement worker resume an interrupted publication.
-- The old legacy trusted counter is untouched.
CREATE TABLE qualified_audience_publication (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    generation bigint NOT NULL DEFAULT 0,
    phase text NOT NULL DEFAULT 'disabled'
        CHECK (phase IN ('disabled', 'preparing', 'building', 'draining', 'ready')),
    policy text,
    snapshot_at timestamptz,
    electorate_at timestamptz,
    moderation_revision bigint,
    expires_at timestamptz,
    published_at timestamptz,
    invalidated boolean NOT NULL DEFAULT false
);
INSERT INTO qualified_audience_publication DEFAULT VALUES;

-- Existing moderation owns the account set. A singleton revision lets readers
-- recognize a superseded electorate without scanning that set on each request.
CREATE TABLE qualified_audience_moderation (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    revision bigint NOT NULL DEFAULT 0
);
INSERT INTO qualified_audience_moderation DEFAULT VALUES;

CREATE FUNCTION advance_qualified_audience_moderation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NOT EXISTS (SELECT 1 FROM qualification_spam_new) THEN RETURN NULL; END IF;
    ELSIF TG_OP = 'DELETE' THEN
        IF NOT EXISTS (SELECT 1 FROM qualification_spam_old) THEN RETURN NULL; END IF;
    ELSIF TG_OP = 'UPDATE' THEN
        IF NOT EXISTS (
            (SELECT pubkey FROM qualification_spam_old EXCEPT SELECT pubkey FROM qualification_spam_new)
            UNION ALL
            (SELECT pubkey FROM qualification_spam_new EXCEPT SELECT pubkey FROM qualification_spam_old)
        ) THEN RETURN NULL; END IF;
    END IF;
    UPDATE qualified_audience_moderation SET revision=revision+1 WHERE singleton;
    RETURN NULL;
END;
$$;

CREATE TRIGGER qualified_audience_spam_insert AFTER INSERT ON spam_accounts
    REFERENCING NEW TABLE AS qualification_spam_new
    FOR EACH STATEMENT EXECUTE FUNCTION advance_qualified_audience_moderation();
CREATE TRIGGER qualified_audience_spam_delete AFTER DELETE ON spam_accounts
    REFERENCING OLD TABLE AS qualification_spam_old
    FOR EACH STATEMENT EXECUTE FUNCTION advance_qualified_audience_moderation();
CREATE TRIGGER qualified_audience_spam_update AFTER UPDATE ON spam_accounts
    REFERENCING OLD TABLE AS qualification_spam_old NEW TABLE AS qualification_spam_new
    FOR EACH STATEMENT EXECUTE FUNCTION advance_qualified_audience_moderation();
CREATE TRIGGER qualified_audience_spam_truncate AFTER TRUNCATE ON spam_accounts
    FOR EACH STATEMENT EXECUTE FUNCTION advance_qualified_audience_moderation();

CREATE TABLE qualified_audience_voters (
    pubkey text PRIMARY KEY
);

CREATE SEQUENCE qualified_audience_dirty_revision AS bigint;
CREATE TABLE qualified_audience_dirty_targets (
    pubkey text PRIMARY KEY,
    revision bigint NOT NULL DEFAULT nextval('qualified_audience_dirty_revision')
);

-- A single sparse copy serves and stages; values are withheld during builds.
-- An unclean PostgreSQL restart empties BOTH tables. The seal distinguishes an
-- intact count of zero from missing scratch data. Reads use the primary.
CREATE UNLOGGED TABLE qualified_audience_counts (
    pubkey text PRIMARY KEY,
    follower_count bigint NOT NULL CHECK (follower_count > 0)
);
CREATE UNLOGGED TABLE qualified_audience_count_seal (
    generation bigint PRIMARY KEY
);

-- The publisher uses exclusive (15704, 2) only for short phase boundaries.
-- Graph writers participate at statement granularity, including FK cascades.
-- A long aggregation does not hold a lock against edge writers.
CREATE FUNCTION mark_qualified_audience_edges_dirty() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    active_phase text;
    capture_until timestamptz;
BEGIN
    IF current_setting('transaction_isolation') = 'read committed' AND EXISTS (
        SELECT 1 FROM qualified_audience_publication WHERE singleton AND phase = 'disabled'
    ) THEN
        -- Initial activation excludes all edge writers before committing the
        -- preparing phase, including transactions that take this fast path.
        RETURN NULL;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(15704, 2);
    IF current_setting('transaction_isolation') = 'read committed' THEN
        SELECT phase, expires_at INTO active_phase, capture_until
        FROM qualified_audience_publication WHERE singleton;
    ELSE
        -- A writer with a snapshot predating a phase boundary must retry
        -- instead of committing a change the publisher could miss.
        SELECT phase, expires_at INTO active_phase, capture_until
        FROM qualified_audience_publication WHERE singleton FOR SHARE;
    END IF;
    IF active_phase = 'disabled'
        OR capture_until <= statement_timestamp() THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'TRUNCATE' THEN
        UPDATE qualified_audience_publication SET invalidated = true WHERE singleton;
    ELSIF TG_OP = 'INSERT' THEN
        INSERT INTO qualified_audience_dirty_targets(pubkey)
        SELECT DISTINCT e.followed_pubkey
        FROM qualification_new e
        WHERE e.follower_pubkey <> e.followed_pubkey
          AND e.followed_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
          AND (active_phase = 'preparing' OR EXISTS (
              SELECT 1 FROM qualified_audience_voters v WHERE v.pubkey = e.follower_pubkey
          ))
        ORDER BY e.followed_pubkey
        ON CONFLICT (pubkey) DO UPDATE SET revision = EXCLUDED.revision;
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO qualified_audience_dirty_targets(pubkey)
        SELECT DISTINCT e.followed_pubkey
        FROM qualification_old e
        WHERE e.follower_pubkey <> e.followed_pubkey
          AND e.followed_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
          AND (active_phase = 'preparing' OR EXISTS (
              SELECT 1 FROM qualified_audience_voters v WHERE v.pubkey = e.follower_pubkey
          ))
        ORDER BY e.followed_pubkey
        ON CONFLICT (pubkey) DO UPDATE SET revision = EXCLUDED.revision;
    ELSE
        INSERT INTO qualified_audience_dirty_targets(pubkey)
        SELECT DISTINCT e.followed_pubkey
        FROM (
            (SELECT follower_pubkey, followed_pubkey FROM qualification_old
             EXCEPT SELECT follower_pubkey, followed_pubkey FROM qualification_new)
            UNION ALL
            (SELECT follower_pubkey, followed_pubkey FROM qualification_new
             EXCEPT SELECT follower_pubkey, followed_pubkey FROM qualification_old)
        ) e
        WHERE e.follower_pubkey <> e.followed_pubkey
          AND e.followed_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
          AND (active_phase = 'preparing' OR EXISTS (
              SELECT 1 FROM qualified_audience_voters v WHERE v.pubkey = e.follower_pubkey
          ))
        ORDER BY e.followed_pubkey
        ON CONFLICT (pubkey) DO UPDATE SET revision = EXCLUDED.revision;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER qualified_audience_edges_insert AFTER INSERT ON follower_edges
    REFERENCING NEW TABLE AS qualification_new
    FOR EACH STATEMENT EXECUTE FUNCTION mark_qualified_audience_edges_dirty();
CREATE TRIGGER qualified_audience_edges_delete AFTER DELETE ON follower_edges
    REFERENCING OLD TABLE AS qualification_old
    FOR EACH STATEMENT EXECUTE FUNCTION mark_qualified_audience_edges_dirty();
CREATE TRIGGER qualified_audience_edges_update AFTER UPDATE ON follower_edges
    REFERENCING OLD TABLE AS qualification_old NEW TABLE AS qualification_new
    FOR EACH STATEMENT EXECUTE FUNCTION mark_qualified_audience_edges_dirty();
CREATE TRIGGER qualified_audience_edges_truncate AFTER TRUNCATE ON follower_edges
    FOR EACH STATEMENT EXECUTE FUNCTION mark_qualified_audience_edges_dirty();

CREATE FUNCTION read_qualified_follower_count(p_pubkey text, p_observed_verified boolean)
RETURNS TABLE(status text, follower_count bigint, generation bigint,
              electorate_as_of timestamptz, published_at timestamptz,
              expires_at timestamptz, policy text, moderation_revision bigint)
LANGUAGE sql STABLE AS $$
    SELECT status, CASE WHEN status = 'ready' THEN COALESCE(c.follower_count, 0) END,
           NULLIF(p.generation, 0), p.electorate_at, p.published_at, p.expires_at, p.policy, p.moderation_revision
    FROM qualified_audience_publication p
    JOIN qualified_audience_moderation m USING (singleton)
    LEFT JOIN qualified_audience_count_seal s ON s.generation = p.generation
    LEFT JOIN qualified_audience_counts c ON c.pubkey = p_pubkey
    LEFT JOIN qualified_audience_dirty_targets d ON d.pubkey = p_pubkey
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN p.phase = 'disabled' THEN 'unknown'
            WHEN p.expires_at <= statement_timestamp() THEN 'stale'
            WHEN p.phase <> 'ready' OR p.invalidated OR p.moderation_revision IS DISTINCT FROM m.revision THEN 'pending'
            WHEN s.generation IS NULL THEN 'unavailable'
            WHEN p_observed_verified IS NOT TRUE THEN 'unknown'
            WHEN d.pubkey IS NOT NULL THEN 'pending'
            ELSE 'ready'
        END
    ) readiness(status)
    WHERE p.singleton;
$$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'nostrmash_runtime') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE ON qualified_audience_publication,
            qualified_audience_voters, qualified_audience_dirty_targets,
            qualified_audience_counts, qualified_audience_count_seal TO nostrmash_runtime;
        GRANT SELECT, UPDATE ON qualified_audience_moderation TO nostrmash_runtime;
        GRANT USAGE ON SEQUENCE qualified_audience_dirty_revision TO nostrmash_runtime;
    END IF;
END;
$$;
