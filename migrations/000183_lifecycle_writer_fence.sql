-- Stage the mixed-version write barrier without changing the active policy
-- or adding statement work to any legacy hot path.
LOCK TABLE lifecycle_policy_state IN ACCESS EXCLUSIVE MODE NOWAIT;
LOCK TABLE lifecycle_policy_generations IN SHARE ROW EXCLUSIVE MODE NOWAIT;
ALTER TABLE lifecycle_policy_state
    ADD COLUMN active_digest text,
    ADD FOREIGN KEY (active_generation,active_digest) REFERENCES lifecycle_policy_generations(generation,digest),
    ADD CHECK ((active_generation=0)=(active_digest IS NULL));

-- The transaction-local token is a version fence for authorized DB writers.
-- Table privileges and the authority owner still govern authorization.
CREATE FUNCTION lifecycle_bind_active_writer(generation bigint, digest text) RETURNS void
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    PERFORM 1 FROM lifecycle_policy_state s
    WHERE s.singleton AND s.active_generation=generation AND s.active_digest=digest AND generation>0 FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'lifecycle writer generation disagrees with active authority' USING ERRCODE='55000';
    END IF;
    PERFORM set_config('nostrmash.lifecycle_generation',generation::text,true);
    PERFORM set_config('nostrmash.lifecycle_digest',digest,true);
END $$;

CREATE FUNCTION require_active_lifecycle_writer() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    observed_generation bigint;
    observed_digest text;
BEGIN
    EXECUTE format('SELECT active_generation,active_digest FROM %I.lifecycle_policy_state WHERE singleton FOR SHARE', TG_TABLE_SCHEMA)
        INTO STRICT observed_generation,observed_digest;
    IF observed_generation>0 AND (
        current_setting('nostrmash.lifecycle_generation',true) IS DISTINCT FROM observed_generation::text OR
        current_setting('nostrmash.lifecycle_digest',true) IS DISTINCT FROM observed_digest
    ) THEN
        RAISE EXCEPTION 'unbound or stale lifecycle writer' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $$;

REVOKE ALL ON FUNCTION require_active_lifecycle_writer() FROM PUBLIC;

DO $$
DECLARE
    relation_name text;
    fenced_tables constant text[] := ARRAY[
        'events','event_relays','event_references','ingest_checkpoints','kind_census_events',
        'replaceable_state','contact_lists_latest','follower_edges','search_documents','pending_meilisearch_syncs'
    ];
BEGIN
    -- Refuse busy writers without queueing behind one while holding the
    -- trigger DDL locks on other hot relations.
    FOREACH relation_name IN ARRAY fenced_tables LOOP
        EXECUTE format('LOCK TABLE %I IN SHARE ROW EXCLUSIVE MODE NOWAIT',relation_name);
    END LOOP;
    FOREACH relation_name IN ARRAY fenced_tables LOOP
        EXECUTE format('CREATE TRIGGER lifecycle_write_barrier BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON %I'
            ' FOR EACH STATEMENT EXECUTE FUNCTION require_active_lifecycle_writer()',relation_name);
        EXECUTE format('ALTER TABLE %I DISABLE TRIGGER lifecycle_write_barrier',relation_name);
    END LOOP;
END $$;
