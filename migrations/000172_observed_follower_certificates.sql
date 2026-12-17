SET LOCAL lock_timeout = '2s';

-- Sparse, opt-in counter baselines for accounts that exceed the public scan
-- budget. A NULL count records that the target still needs verification.
CREATE TABLE observed_follower_certificates (
    pubkey TEXT PRIMARY KEY CHECK (pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'),
    follower_count BIGINT CHECK (follower_count >= 0),
    certified_at TIMESTAMPTZ,
    CHECK ((follower_count IS NULL) = (certified_at IS NULL))
);

CREATE FUNCTION enroll_observed_follower_certificate(p_pubkey TEXT)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    -- Enrollment is a short, separate transaction. Exclude overlapping edge
    -- writers until registration is visible to their statement triggers.
    LOCK TABLE follower_edges IN SHARE ROW EXCLUSIVE MODE NOWAIT;
    IF EXISTS (SELECT FROM observed_follower_certificates WHERE pubkey = p_pubkey) THEN
        RETURN true;
    END IF;
    IF (SELECT count(*) FROM observed_follower_certificates) >= 10000 THEN
        RETURN false;
    END IF;
    INSERT INTO observed_follower_certificates (pubkey) VALUES (p_pubkey);
    RETURN true;
END;
$$;

-- A replacement can delete a retained edge and insert it again. Acquire
-- the union before either statement so opposite replacements cannot acquire
-- disjoint first-statement locks and then wait on one another.
CREATE FUNCTION lock_observed_follower_certificates(p_previous text[], p_next text[])
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    -- Enrollment takes SHARE ROW EXCLUSIVE NOWAIT. Hold the same table lock
    -- the edge DML will need so no newly enrolled target can be missed.
    LOCK TABLE follower_edges IN ROW EXCLUSIVE MODE;
    PERFORM c.pubkey
    FROM observed_follower_certificates c
    JOIN (
        SELECT pubkey FROM unnest(p_previous) AS previous(pubkey)
        UNION
        SELECT pubkey FROM unnest(p_next) AS next(pubkey)
    ) targets USING (pubkey)
    ORDER BY c.pubkey COLLATE "C"
    FOR UPDATE OF c;
END;
$$;

CREATE FUNCTION certify_observed_follower_count(p_pubkey TEXT, p_edge_limit integer)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_candidates bigint;
    v_valid bigint;
    v_conflicts bigint;
BEGIN
    IF p_edge_limit IS NULL OR p_edge_limit NOT BETWEEN 1 AND 100000 THEN
        RAISE EXCEPTION 'invalid observed follower certification edge budget';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'observed follower certification requires read committed';
    END IF;
    PERFORM 1 FROM observed_follower_certificates WHERE pubkey = p_pubkey FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'not_enrolled';
    END IF;

    -- The edge sentinel is cheap and must run before any source proof.
    -- The certificate lock fences all cardinality changes to this target.
    SELECT count(*) INTO v_candidates FROM (
        SELECT 1 FROM follower_edges
        WHERE followed_pubkey = p_pubkey
        ORDER BY follower_pubkey
        LIMIT p_edge_limit + 1
    ) candidates;
    IF v_candidates > p_edge_limit THEN
        UPDATE observed_follower_certificates SET follower_count = NULL, certified_at = NULL
        WHERE pubkey = p_pubkey;
        RETURN 'edge_budget';
    END IF;

    WITH incoming AS MATERIALIZED (
        SELECT follower_pubkey, source_event_id, contact_list_created_at
        FROM follower_edges
        WHERE followed_pubkey = p_pubkey
        ORDER BY follower_pubkey
        LIMIT p_edge_limit + 1
    )
    SELECT count(*), count(*) FILTER (WHERE proof.pubkey IS NULL)
    INTO v_valid, v_conflicts
    FROM incoming i
    -- Limit the proof to parameterized source lookups, including for large
    -- targets. A cross-graph scan is outside the operator repair budget.
    LEFT JOIN LATERAL (
        SELECT c.pubkey
        FROM contact_lists_latest c
        JOIN replaceable_state r ON r.pubkey = c.pubkey AND r.kind = 3 AND r.d_tag = ''
            AND r.event_id = c.event_id AND r.created_at = c.created_at
        JOIN events e ON e.id = c.event_id AND e.pubkey = c.pubkey
            AND e.kind = 3 AND e.created_at = c.created_at
        WHERE c.pubkey = i.follower_pubkey
            AND c.event_id = i.source_event_id AND c.created_at = i.contact_list_created_at
            AND jsonb_typeof(c.contacts_json) = 'array' AND c.contacts_json ? p_pubkey
        LIMIT 1
    ) proof ON true
    WHERE i.follower_pubkey <> p_pubkey AND i.follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$';

    IF v_conflicts > 0 THEN
        UPDATE observed_follower_certificates SET follower_count = NULL, certified_at = NULL
        WHERE pubkey = p_pubkey;
        RETURN 'projection_conflict';
    END IF;
    IF v_valid = 0 AND NOT EXISTS (
        SELECT FROM observed_follower_certificates WHERE pubkey = p_pubkey AND follower_count IS NOT NULL
        UNION ALL SELECT FROM contact_lists_latest WHERE pubkey = p_pubkey
        UNION ALL SELECT FROM profiles_latest WHERE pubkey = p_pubkey
    ) THEN
        RETURN 'unassessed_target';
    END IF;
    UPDATE observed_follower_certificates
    SET follower_count = v_valid, certified_at = clock_timestamp()
    WHERE pubkey = p_pubkey;
    RETURN 'ready';
END;
$$;

CREATE FUNCTION apply_observed_follower_certificate_deltas()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_added text := 'SELECT NULL::text AS followed_pubkey, NULL::text AS follower_pubkey,
        NULL::text AS source_event_id, NULL::bigint AS contact_list_created_at WHERE false';
    v_removed text := 'SELECT NULL::text AS followed_pubkey, NULL::text AS follower_pubkey WHERE false';
BEGIN
    -- An older repeatable-read writer could miss a newly enrolled target.
    -- The projection, deletion and retention writers use read committed.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'observed follower deltas require read committed';
    END IF;
    IF NOT EXISTS (SELECT FROM observed_follower_certificates) THEN
        RETURN NULL;
    END IF;
    IF TG_OP IN ('INSERT', 'UPDATE') THEN
        v_added := 'SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at
            FROM inserted_edges';
    END IF;
    IF TG_OP IN ('DELETE', 'UPDATE') THEN
        v_removed := 'SELECT followed_pubkey, follower_pubkey FROM deleted_edges';
    END IF;
    EXECUTE format($query$
        WITH affected AS MATERIALIZED (
            SELECT c.pubkey, sum(changes.delta) AS delta,
                bool_or(changes.delta = 1 AND cl.pubkey IS NULL) AS conflict
            FROM (
                SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                    1 AS delta FROM (%s) added
                UNION ALL
                SELECT followed_pubkey, follower_pubkey, NULL, NULL, -1 AS delta FROM (%s) removed
            ) changes
            JOIN observed_follower_certificates c ON c.pubkey = changes.followed_pubkey
            LEFT JOIN contact_lists_latest cl ON changes.delta = 1 AND cl.pubkey = changes.follower_pubkey
                AND cl.event_id = changes.source_event_id AND cl.created_at = changes.contact_list_created_at
                AND jsonb_typeof(cl.contacts_json) = 'array'
                AND cl.contacts_json ? changes.followed_pubkey
            WHERE changes.follower_pubkey <> c.pubkey
                AND changes.follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
            GROUP BY c.pubkey
            HAVING sum(changes.delta) <> 0 OR bool_or(changes.delta = 1 AND cl.pubkey IS NULL)
        ), locked AS MATERIALIZED (
            SELECT c.pubkey, a.delta, a.conflict
            FROM observed_follower_certificates c JOIN affected a USING (pubkey)
            ORDER BY c.pubkey COLLATE "C"
            FOR UPDATE OF c
        )
        UPDATE observed_follower_certificates c
        SET follower_count = CASE WHEN NOT l.conflict AND c.follower_count + l.delta >= 0 THEN c.follower_count + l.delta END,
            certified_at = CASE WHEN NOT l.conflict AND c.follower_count + l.delta >= 0 THEN c.certified_at END
        FROM locked l
        WHERE c.pubkey = l.pubkey
    $query$, v_added, v_removed);
    RETURN NULL;
END;
$$;

CREATE TRIGGER observed_follower_edges_inserted AFTER INSERT ON follower_edges
    REFERENCING NEW TABLE AS inserted_edges FOR EACH STATEMENT
    EXECUTE FUNCTION apply_observed_follower_certificate_deltas();
CREATE TRIGGER observed_follower_edges_deleted AFTER DELETE ON follower_edges
    REFERENCING OLD TABLE AS deleted_edges FOR EACH STATEMENT
    EXECUTE FUNCTION apply_observed_follower_certificate_deltas();
CREATE TRIGGER observed_follower_edges_updated AFTER UPDATE ON follower_edges
    REFERENCING OLD TABLE AS deleted_edges NEW TABLE AS inserted_edges FOR EACH STATEMENT
    EXECUTE FUNCTION apply_observed_follower_certificate_deltas();

CREATE FUNCTION invalidate_observed_follower_certificates_on_truncate()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE observed_follower_certificates SET follower_count = NULL, certified_at = NULL;
    RETURN NULL;
END;
$$;

CREATE TRIGGER observed_follower_edges_truncated AFTER TRUNCATE ON follower_edges
    FOR EACH STATEMENT EXECUTE FUNCTION invalidate_observed_follower_certificates_on_truncate();

-- Enrollment and absolute verification are operator operations. The
-- application can read certificates and maintain them through edge writes.
REVOKE EXECUTE ON FUNCTION enroll_observed_follower_certificate(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION certify_observed_follower_count(text, integer) FROM PUBLIC;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'nostrmash_runtime') THEN
        REVOKE EXECUTE ON FUNCTION enroll_observed_follower_certificate(text) FROM nostrmash_runtime;
        REVOKE EXECUTE ON FUNCTION certify_observed_follower_count(text, integer) FROM nostrmash_runtime;
        GRANT SELECT, UPDATE ON observed_follower_certificates TO nostrmash_runtime;
    END IF;
END;
$$;
