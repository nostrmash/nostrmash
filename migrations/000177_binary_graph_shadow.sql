-- Disposable expandable shadow. No reads or production authority switch.
CREATE TABLE binary_graph_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    mirror_enabled boolean NOT NULL DEFAULT false
);

CREATE TABLE graph_source_proofs (
    source bytea PRIMARY KEY CHECK (octet_length(source) = 32),
    event_id text UNIQUE NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    CHECK (event_id = encode(source,'hex'))
);

CREATE TABLE follower_edges_binary (
    followed bytea NOT NULL CHECK (octet_length(followed) = 32),
    follower bytea NOT NULL CHECK (octet_length(follower) = 32),
    source bytea NOT NULL REFERENCES graph_source_proofs(source) ON DELETE CASCADE,
    contact_list_created_at bigint NOT NULL,
    derivation_version integer NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (followed,follower)
);
CREATE INDEX follower_edges_binary_incoming
    ON follower_edges_binary (followed,contact_list_created_at DESC,source DESC,follower);
CREATE INDEX follower_edges_binary_outgoing ON follower_edges_binary (follower,followed);
CREATE INDEX follower_edges_binary_source ON follower_edges_binary (source);
ALTER TABLE follower_edges_binary SET (
    autovacuum_vacuum_scale_factor=0,
    autovacuum_vacuum_threshold=100000,
    autovacuum_analyze_scale_factor=0,
    autovacuum_analyze_threshold=100000
);

CREATE FUNCTION graph_canonical_key(key_text text) RETURNS bytea
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
BEGIN
    IF key_text COLLATE "C" !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'noncanonical graph key in binary shadow';
    END IF;
    RETURN decode(key_text,'hex');
END $$;

CREATE FUNCTION graph_mirror_current_proof() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM binary_graph_control WHERE mirror_enabled) THEN
        RETURN NULL;
    END IF;
    -- Includes empty contact lists, which have a signed winner but no edges.
    IF NOT EXISTS (
        SELECT FROM new_winners w LEFT JOIN events e ON e.id=w.event_id
        WHERE e.id IS NULL OR (e.kind,e.pubkey,e.created_at) IS DISTINCT FROM (3,w.pubkey,w.created_at)
    ) THEN
        INSERT INTO graph_source_proofs(source,event_id)
        SELECT DISTINCT graph_canonical_key(event_id),event_id FROM new_winners
        ORDER BY 1 ON CONFLICT DO NOTHING;
    ELSE
        RAISE EXCEPTION 'binary graph winner lacks matching canonical source';
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION graph_mirror_edges() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM binary_graph_control WHERE mirror_enabled) THEN
        RETURN NULL;
    END IF;
    IF TG_OP='TRUNCATE' THEN
        TRUNCATE follower_edges_binary;
        RETURN NULL;
    END IF;
    IF TG_OP IN ('DELETE','UPDATE') THEN
        DELETE FROM follower_edges_binary b USING old_edges e
        WHERE (b.followed,b.follower)=(graph_canonical_key(e.followed_pubkey),graph_canonical_key(e.follower_pubkey))
        AND b.source=graph_canonical_key(e.source_event_id);
    END IF;
    IF TG_OP IN ('INSERT','UPDATE') THEN
        IF EXISTS (
            SELECT FROM new_edges n LEFT JOIN events e ON e.id=n.source_event_id
            WHERE e.id IS NULL OR (e.kind,e.pubkey,e.created_at)
                         IS DISTINCT FROM (3,n.follower_pubkey,n.contact_list_created_at)
        ) THEN
            RAISE EXCEPTION 'binary graph edge lacks matching canonical source';
        END IF;
        INSERT INTO graph_source_proofs(source,event_id)
        SELECT DISTINCT graph_canonical_key(source_event_id),source_event_id FROM new_edges
        ORDER BY 1 ON CONFLICT DO NOTHING;
        INSERT INTO follower_edges_binary (followed,follower,source,contact_list_created_at,derivation_version,updated_at)
        SELECT graph_canonical_key(followed_pubkey),graph_canonical_key(follower_pubkey),graph_canonical_key(source_event_id),
               contact_list_created_at,derivation_version,updated_at FROM new_edges ORDER BY 1,2
        ON CONFLICT(followed,follower) DO UPDATE SET source=EXCLUDED.source,
            contact_list_created_at=EXCLUDED.contact_list_created_at,
            derivation_version=EXCLUDED.derivation_version,updated_at=EXCLUDED.updated_at;
    END IF;
    RETURN NULL;
END $$;

CREATE TRIGGER graph_shadow_winner_insert AFTER INSERT ON contact_lists_latest
    REFERENCING NEW TABLE AS new_winners FOR EACH STATEMENT EXECUTE FUNCTION graph_mirror_current_proof();
CREATE TRIGGER graph_shadow_winner_update AFTER UPDATE ON contact_lists_latest
    REFERENCING NEW TABLE AS new_winners FOR EACH STATEMENT EXECUTE FUNCTION graph_mirror_current_proof();
CREATE TRIGGER graph_shadow_edge_insert AFTER INSERT ON follower_edges
    REFERENCING NEW TABLE AS new_edges FOR EACH STATEMENT EXECUTE FUNCTION graph_mirror_edges();
CREATE TRIGGER graph_shadow_edge_update AFTER UPDATE ON follower_edges
    REFERENCING NEW TABLE AS new_edges OLD TABLE AS old_edges FOR EACH STATEMENT EXECUTE FUNCTION graph_mirror_edges();
CREATE TRIGGER graph_shadow_edge_delete AFTER DELETE ON follower_edges
    REFERENCING OLD TABLE AS old_edges FOR EACH STATEMENT EXECUTE FUNCTION graph_mirror_edges();
CREATE TRIGGER graph_shadow_edge_truncate AFTER TRUNCATE ON follower_edges
    FOR EACH STATEMENT EXECUTE FUNCTION graph_mirror_edges();

-- Re-runnable signer seed for use on the shadow. The controller must install
-- mirrors before scanning legacy signers and verify at a common snapshot
-- after completing the scan. Use one transaction per signer.
CREATE FUNCTION graph_seed_signer(signer text) RETURNS integer
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    signer_key bytea := graph_canonical_key(signer);
    inserted integer;
BEGIN
    IF NOT EXISTS (SELECT FROM binary_graph_control WHERE mirror_enabled) THEN
        RAISE EXCEPTION 'enable the disposable mirror before copying';
    END IF;
    PERFORM relay_intel_lock_coordinate(signer,3,'');
    IF EXISTS (
        SELECT FROM follower_edges f LEFT JOIN events e ON e.id=f.source_event_id
        WHERE f.follower_pubkey=signer AND (e.id IS NULL OR
            (e.kind,e.pubkey,e.created_at) IS DISTINCT FROM (3,signer,f.contact_list_created_at))
    ) OR EXISTS (
        SELECT FROM contact_lists_latest c LEFT JOIN events e ON e.id=c.event_id
        WHERE c.pubkey=signer AND (e.id IS NULL OR (e.kind,e.pubkey,e.created_at) IS DISTINCT FROM (3,signer,c.created_at))
    ) THEN
        RAISE EXCEPTION 'legacy graph source mismatch while seeding';
    END IF;
    -- Lock existing text edges to cover racing source expiry or a direct
    -- importer that does not take the app coordinate lock.
    PERFORM 1 FROM follower_edges WHERE follower_pubkey=signer ORDER BY followed_pubkey FOR KEY SHARE;
    INSERT INTO graph_source_proofs(source,event_id)
    SELECT graph_canonical_key(id),id FROM (
        SELECT event_id AS id FROM contact_lists_latest WHERE pubkey=signer
        UNION SELECT source_event_id FROM follower_edges WHERE follower_pubkey=signer
    ) sources ORDER BY 1 ON CONFLICT DO NOTHING;
    DELETE FROM follower_edges_binary WHERE follower=signer_key;
    INSERT INTO follower_edges_binary(followed,follower,source,contact_list_created_at,derivation_version,updated_at)
    SELECT graph_canonical_key(followed_pubkey),signer_key,graph_canonical_key(source_event_id),
           contact_list_created_at,derivation_version,updated_at
    FROM follower_edges WHERE follower_pubkey=signer ORDER BY followed_pubkey;
    GET DIAGNOSTICS inserted=ROW_COUNT;
    RETURN inserted;
END $$;
