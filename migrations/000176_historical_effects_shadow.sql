-- Shadow storage only. Scope creation and historical cutover are separate
-- operations. Installing this migration does not activate a scope.
CREATE TABLE historical_effect_scope (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    epoch text NOT NULL CHECK (epoch <> ''),
    first_day date NOT NULL,
    filter_version text NOT NULL CHECK (filter_version <> ''),
    derivation_version integer NOT NULL CHECK (derivation_version > 0),
    authority_from date,
    prune_sealed boolean NOT NULL DEFAULT false,
    closed_through date NOT NULL,
    CHECK (closed_through >= first_day - 1),
    CHECK (authority_from IS NULL OR authority_from = first_day)
);

CREATE TABLE historical_effect_days (
    day date PRIMARY KEY,
    epoch text NOT NULL,
    authoritative boolean NOT NULL DEFAULT false,
    revision bigint NOT NULL DEFAULT 0,
    sealed_at timestamptz,
    evidence_retired_at timestamptz,
    -- Coverage credentials only describe locally recorded admission.
    -- A missing lane acknowledgement makes even a zero-work day partial.
    stored_covered boolean NOT NULL DEFAULT false,
    census_covered boolean NOT NULL DEFAULT false,
    partial_reason text,
    stored_count bigint,
    census_count bigint,
    observed_count bigint,
    CHECK ((sealed_at IS NULL) = (observed_count IS NULL))
);
CREATE INDEX historical_effect_days_pending_retirement ON historical_effect_days(day)
    WHERE sealed_at IS NOT NULL AND evidence_retired_at IS NULL;
CREATE INDEX historical_effect_days_authority ON historical_effect_days(day) WHERE authoritative;

CREATE TABLE historical_effects (
    -- Validated lowercase IDs use 32 bytes. Noncanonical legacy IDs use
    -- an unambiguous prefix plus the untouched UTF-8 bytes.
    event_key bytea PRIMARY KEY CHECK (octet_length(event_key) = 32 OR
        (octet_length(event_key) >= 33 AND get_byte(event_key, 0) = 1)),
    day date NOT NULL REFERENCES historical_effect_days(day),
    kind integer NOT NULL,
    author text NOT NULL,
    stored_at timestamptz,
    census_at timestamptz,
    kind_applied_at timestamptz,
    attribute_applied_at timestamptz,
    attribute_version integer,
    client text,
    proxy text,
    warning boolean,
    pow boolean,
    CHECK (stored_at IS NOT NULL OR census_at IS NOT NULL),
    CHECK (attribute_applied_at IS NULL OR (stored_at IS NOT NULL AND attribute_version IS NOT NULL
        AND client IS NOT NULL AND proxy IS NOT NULL AND warning IS NOT NULL AND pow IS NOT NULL))
);
CREATE INDEX historical_effects_day_key ON historical_effects (day, event_key);

CREATE TABLE historical_kind_members (
    day date NOT NULL REFERENCES historical_effect_days(day),
    kind integer NOT NULL,
    pubkey text NOT NULL,
    PRIMARY KEY (day, kind, pubkey)
);
CREATE TABLE historical_kind_totals (
    day date NOT NULL REFERENCES historical_effect_days(day),
    kind integer NOT NULL,
    events bigint NOT NULL,
    author_days bigint NOT NULL,
    PRIMARY KEY (day, kind)
);

CREATE TABLE historical_attribute_totals (
    day date NOT NULL REFERENCES historical_effect_days(day),
    kind integer NOT NULL,
    client text NOT NULL,
    proxy text NOT NULL,
    warning boolean NOT NULL,
    pow boolean NOT NULL,
    events bigint NOT NULL,
    PRIMARY KEY (day, kind, client, proxy, warning, pow)
);
CREATE TABLE historical_client_members (
    day date NOT NULL REFERENCES historical_effect_days(day),
    client text NOT NULL,
    pubkey text NOT NULL,
    PRIMARY KEY (day, client, pubkey)
);

CREATE FUNCTION historical_exact_key(id text) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN id COLLATE "C" ~ '^[0-9a-f]{64}$' THEN decode(id, 'hex')
        ELSE decode('01' || repeat('00', 32), 'hex') || convert_to(id, 'UTF8') END
$$;

-- Writers take the same date lock as sealing, before locking an event.
-- The namespace is dedicated to authored-day historical effects.
CREATE FUNCTION historical_lock_day(d date) RETURNS void
LANGUAGE sql AS $$
    SELECT pg_advisory_xact_lock_shared(1760334147, d - date '2000-01-01')
$$;

-- Only a separately fenced cutover may set authority_from, after checking
-- that both legacy writers are stopped and all new-cohort totals are empty.
-- Once active, old dates are read-only and unverified legacy coverage stays
-- unknown. The day lock and admitted obligation still govern delayed work.
CREATE FUNCTION historical_owns_totals() RETURNS boolean
LANGUAGE sql STABLE SET search_path FROM CURRENT AS $$
    SELECT EXISTS (SELECT FROM historical_effect_scope WHERE authority_from IS NOT NULL)
           OR EXISTS (SELECT FROM historical_effect_days WHERE authoritative)
$$;

-- Admission is called in the canonical insert and census transactions.
-- 'late' and 'outside_scope' never change canonical admission.
CREATE FUNCTION historical_admit(id text, d date, k integer, a text, lane text)
RETURNS text LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    scope_row historical_effect_scope%ROWTYPE;
    day_row historical_effect_days%ROWTYPE;
    effect historical_effects%ROWTYPE;
    event_id bytea := historical_exact_key(id);
    accepted_at timestamptz := statement_timestamp();
BEGIN
    SELECT * INTO scope_row FROM historical_effect_scope;
    IF NOT FOUND OR d < scope_row.first_day OR
        (scope_row.authority_from IS NULL AND historical_owns_totals()) THEN
        RETURN 'outside_scope';
    END IF;
    IF d < (clock_timestamp() AT TIME ZONE 'UTC')::date - 35 OR d <= scope_row.closed_through THEN
        RETURN 'late';
    END IF;
    IF lane NOT IN ('stored','census') THEN
        RAISE EXCEPTION 'invalid historical lane';
    END IF;
    PERFORM historical_lock_day(d);
    -- Recheck the clock after a wait. An admission and its closure cannot
    -- pass over one another.
    IF d < (clock_timestamp() AT TIME ZONE 'UTC')::date - 35 THEN
        RETURN 'late';
    END IF;
    SELECT * INTO day_row FROM historical_effect_days WHERE day = d FOR UPDATE;
    IF NOT FOUND OR day_row.epoch <> scope_row.epoch THEN
        RETURN 'outside_scope';
    END IF;
    IF day_row.sealed_at IS NOT NULL THEN
        RETURN 'late';
    END IF;
    INSERT INTO historical_effects (event_key,day,kind,author,stored_at,census_at)
    VALUES (event_id,d,k,a,CASE WHEN lane='stored' THEN accepted_at END,
                          CASE WHEN lane='census' THEN accepted_at END)
    ON CONFLICT (event_key) DO NOTHING;
    IF FOUND THEN
        UPDATE historical_effect_days SET revision = revision + 1 WHERE day=d;
        RETURN 'accepted';
    END IF;
    SELECT * INTO effect FROM historical_effects WHERE event_key=event_id FOR UPDATE;
    IF (effect.day, effect.kind, effect.author) IS DISTINCT FROM (d,k,a) THEN
        UPDATE historical_effect_days SET revision = revision + 1, partial_reason='identity_conflict' WHERE day=d;
        RETURN 'conflict';
    END IF;
    UPDATE historical_effects
    SET stored_at=coalesce(stored_at, CASE WHEN lane='stored' THEN accepted_at END),
        census_at=coalesce(census_at, CASE WHEN lane='census' THEN accepted_at END)
    WHERE event_key=event_id AND ((lane='stored' AND stored_at IS NULL) OR (lane='census' AND census_at IS NULL));
    IF FOUND THEN
        UPDATE historical_effect_days SET revision = revision + 1 WHERE day=d;
        RETURN 'accepted';
    END IF;
    RETURN 'duplicate';
END $$;

CREATE FUNCTION historical_apply_kind(id text, d date, lane text)
RETURNS boolean LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    effect historical_effects%ROWTYPE;
    new_author bigint;
BEGIN
    IF lane NOT IN ('stored','census') THEN
        RAISE EXCEPTION 'invalid historical lane';
    END IF;
    IF NOT EXISTS (SELECT FROM historical_effect_scope WHERE first_day <= d AND closed_through < d
        AND (authority_from IS NOT NULL OR NOT historical_owns_totals())) THEN
        RETURN false;
    END IF;
    PERFORM historical_lock_day(d);
    PERFORM 1 FROM historical_effect_days WHERE day=d FOR UPDATE;
    UPDATE historical_effects e SET kind_applied_at=statement_timestamp()
    FROM historical_effect_days p
    WHERE e.event_key=historical_exact_key(id) AND e.day=d AND p.day=d AND p.sealed_at IS NULL
      AND e.kind_applied_at IS NULL
      AND ((lane='stored' AND e.stored_at IS NOT NULL) OR (lane='census' AND e.census_at IS NOT NULL))
    RETURNING e.* INTO effect;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO historical_kind_members(day,kind,pubkey) VALUES(d,effect.kind,effect.author)
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS new_author = ROW_COUNT;
    INSERT INTO historical_kind_totals(day,kind,events,author_days) VALUES(d,effect.kind,1,new_author)
    ON CONFLICT (day,kind) DO UPDATE SET events=historical_kind_totals.events+1,
        author_days=historical_kind_totals.author_days+EXCLUDED.author_days;
    IF historical_owns_totals() THEN
        INSERT INTO kind_author_daily(day,kind,pubkey) VALUES(d,effect.kind,effect.author)
        ON CONFLICT DO NOTHING;
        INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
        SELECT d,effect.kind,events,author_days FROM historical_kind_totals WHERE day=d AND kind=effect.kind
        ON CONFLICT (day,kind) DO UPDATE SET event_count=EXCLUDED.event_count,unique_authors=EXCLUDED.unique_authors;
    END IF;
    UPDATE historical_effect_days SET revision=revision+1 WHERE day=d;
    RETURN true;
END $$;

-- An explicit open-day correction uses recorded original dimensions. A
-- rebuild cannot silently replace a historical observation with a new parser.

CREATE FUNCTION historical_publish_attribute_delta(d date, k integer, c text, p text,
    w boolean, f boolean, delta integer)
RETURNS void LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    client_label text := coalesce(nullif(c,''),'(none)');
    proxy_delta integer := CASE WHEN p='' THEN 0 ELSE delta END;
BEGIN
    IF delta=1 THEN
        INSERT INTO client_daily(day,client,kind,event_count) VALUES(d,client_label,k,1)
        ON CONFLICT (day,client,kind) DO UPDATE SET event_count=client_daily.event_count+1;
    ELSIF delta=-1 THEN
        UPDATE client_daily SET event_count=event_count-1
          WHERE (day,client,kind)=(d,client_label,k) AND event_count>0;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'missing original published client total';
        END IF;
        DELETE FROM client_daily WHERE (day,client,kind)=(d,client_label,k) AND event_count=0;
    ELSE
        RAISE EXCEPTION 'invalid historical attribute delta';
    END IF;
    INSERT INTO content_flags_daily(day,total_count,bridged_count,content_warning_count,pow_count,bridged_by_protocol)
    VALUES(d,delta,proxy_delta,delta*w::integer,delta*f::integer,
      CASE WHEN p='' THEN '{}'::jsonb ELSE jsonb_build_object(p,delta) END)
    ON CONFLICT (day) DO UPDATE SET total_count=content_flags_daily.total_count+delta,
      bridged_count=content_flags_daily.bridged_count+proxy_delta,
      content_warning_count=content_flags_daily.content_warning_count+delta*w::integer,
      pow_count=content_flags_daily.pow_count+delta*f::integer,
      bridged_by_protocol=CASE WHEN p='' THEN content_flags_daily.bridged_by_protocol
           WHEN coalesce((content_flags_daily.bridged_by_protocol->>p)::bigint,0)+delta=0
             THEN content_flags_daily.bridged_by_protocol-p
           ELSE jsonb_set(content_flags_daily.bridged_by_protocol,ARRAY[p],
               to_jsonb(coalesce((content_flags_daily.bridged_by_protocol->>p)::bigint,0)+delta)) END;
END $$;

CREATE FUNCTION historical_correct_attributes(id text, d date, expected_version integer,
    new_version integer, new_client text, new_proxy text, new_warning boolean, new_pow boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    original historical_effects%ROWTYPE;
    event_id bytea := historical_exact_key(id);
BEGIN
    IF new_version <= expected_version THEN
        RAISE EXCEPTION 'historical correction must advance the expected version';
    END IF;
    PERFORM pg_advisory_xact_lock(1760334147, d - date '2000-01-01');
    IF NOT EXISTS (
        SELECT FROM historical_effect_days b JOIN historical_effect_scope s ON b.epoch=s.epoch
        WHERE b.day=d AND s.closed_through<d AND b.sealed_at IS NULL
          AND b.authoritative=(s.authority_from IS NOT NULL)
    ) THEN
        RETURN false;
    END IF;
    SELECT * INTO original FROM historical_effects
        WHERE day=d AND event_key=event_id AND attribute_applied_at IS NOT NULL FOR UPDATE;
    IF NOT FOUND OR original.attribute_version<>expected_version THEN
        RETURN false;
    END IF;
    UPDATE historical_attribute_totals SET events=events-1
        WHERE (day,kind,client,proxy,warning,pow)=(d,original.kind,original.client,original.proxy,original.warning,original.pow)
          AND events>0;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'historical correction lacks original aggregate';
    END IF;
    DELETE FROM historical_attribute_totals
        WHERE (day,kind,client,proxy,warning,pow)=(d,original.kind,original.client,original.proxy,original.warning,original.pow)
          AND events=0;
    UPDATE historical_effects SET attribute_applied_at=NULL WHERE event_key=event_id;
    IF original.client<>'' AND original.client<>new_client AND NOT EXISTS (
        SELECT FROM historical_effects
        WHERE day=d AND author=original.author AND client=original.client AND attribute_applied_at IS NOT NULL
    ) THEN
        DELETE FROM historical_client_members WHERE (day,client,pubkey)=(d,original.client,original.author);
        IF historical_owns_totals() THEN
            DELETE FROM client_author_daily WHERE (day,client,pubkey)=(d,original.client,original.author);
        END IF;
    END IF;
    IF historical_owns_totals() THEN
        PERFORM historical_publish_attribute_delta(d,original.kind,original.client,original.proxy,original.warning,original.pow,-1);
    END IF;
    IF NOT historical_apply_attributes(id,d,new_version,new_client,new_proxy,new_warning,new_pow) THEN
        RAISE EXCEPTION 'historical correction failed to apply replacement';
    END IF;
    RETURN true;
END $$;

-- SQL entry points used by restore and the disposable maintenance rehearsal.
-- Run these with short lock/statement timeouts from a maintenance connection.
CREATE FUNCTION historical_open_day(d date) RETURNS boolean
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF EXISTS (SELECT FROM historical_effect_days WHERE day=d) THEN
        RETURN false;
    END IF;
    PERFORM pg_advisory_xact_lock(1760334147, d - date '2000-01-01');
    INSERT INTO historical_effect_days(day,epoch,authoritative)
    SELECT d,epoch,authority_from IS NOT NULL FROM historical_effect_scope
    WHERE d>=first_day AND d>closed_through
      AND (authority_from IS NOT NULL OR NOT historical_owns_totals())
      AND d >= (clock_timestamp() AT TIME ZONE 'UTC')::date - 35
      AND d <= (clock_timestamp() AT TIME ZONE 'UTC')::date + 1
    ON CONFLICT DO NOTHING;
    RETURN FOUND;
END $$;

-- Pending obligations remain open to their originally accepted derivations.
-- Reconciliation compares identities and aggregate dimensions, not only totals.
CREATE FUNCTION historical_seal_next() RETURNS text
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    scope_row historical_effect_scope%ROWTYPE;
    d date;
    totals record;
    parity boolean;
BEGIN
    -- A distinct advisory key serializes advances without changing the order
    -- of the writers' day and event locks.
    PERFORM pg_advisory_xact_lock(1760334147, -2147483648);
    SELECT * INTO scope_row FROM historical_effect_scope;
    IF NOT FOUND OR (scope_row.authority_from IS NULL AND historical_owns_totals()) THEN
        RETURN 'inactive';
    END IF;
    d := scope_row.closed_through + 1;
    IF d >= (clock_timestamp() AT TIME ZONE 'UTC')::date - 35 THEN
        RETURN 'open';
    END IF;
    PERFORM pg_advisory_xact_lock(1760334147, d - date '2000-01-01');
    INSERT INTO historical_effect_days(day,epoch,authoritative,partial_reason)
        VALUES(d,scope_row.epoch,scope_row.authority_from IS NOT NULL,'missing_day') ON CONFLICT DO NOTHING;
    IF NOT EXISTS(SELECT FROM historical_effect_days WHERE day=d AND epoch=scope_row.epoch AND sealed_at IS NULL) THEN
        RAISE EXCEPTION 'inconsistent historical day frontier';
    END IF;
    IF EXISTS (SELECT FROM historical_effects WHERE day=d AND
            (kind_applied_at IS NULL OR (stored_at IS NOT NULL AND attribute_applied_at IS NULL))) THEN
        RETURN 'pending';
    END IF;
    SELECT count(*) FILTER (WHERE stored_at IS NOT NULL) AS stored,
           count(*) FILTER (WHERE census_at IS NOT NULL) AS census,
           count(*) AS observed INTO totals FROM historical_effects WHERE day=d;
    WITH expected_members AS MATERIALIZED (
        SELECT DISTINCT kind,author AS pubkey FROM historical_effects WHERE day=d
    ), expected_counts AS (
        SELECT kind,count(*) AS events,count(DISTINCT author) AS author_days FROM historical_effects WHERE day=d GROUP BY kind
    ), expected_attributes AS (
        SELECT kind,client,proxy,warning,pow,count(*) AS events
        FROM historical_effects WHERE day=d AND attribute_applied_at IS NOT NULL
        GROUP BY kind,client,proxy,warning,pow
    ), expected_clients AS (
        SELECT DISTINCT client,author AS pubkey
        FROM historical_effects WHERE day=d AND attribute_applied_at IS NOT NULL AND client<>''
    )
    SELECT NOT EXISTS (
        (SELECT * FROM expected_members EXCEPT SELECT kind,pubkey FROM historical_kind_members WHERE day=d)
        UNION ALL (SELECT kind,pubkey FROM historical_kind_members WHERE day=d EXCEPT SELECT * FROM expected_members)
        UNION ALL (SELECT kind,NULL::text FROM (
            (SELECT * FROM expected_counts EXCEPT SELECT kind,events,author_days FROM historical_kind_totals WHERE day=d)
            UNION ALL (SELECT kind,events,author_days FROM historical_kind_totals WHERE day=d EXCEPT SELECT * FROM expected_counts)
        ) AS count_diff)
        UNION ALL (SELECT kind,NULL::text FROM (
            (SELECT * FROM expected_attributes EXCEPT SELECT kind,client,proxy,warning,pow,events FROM historical_attribute_totals WHERE day=d)
            UNION ALL (SELECT kind,client,proxy,warning,pow,events FROM historical_attribute_totals WHERE day=d EXCEPT SELECT * FROM expected_attributes)
        ) AS attribute_diff)
        UNION ALL (SELECT -1,pubkey FROM (
            (SELECT * FROM expected_clients EXCEPT SELECT client,pubkey FROM historical_client_members WHERE day=d)
            UNION ALL (SELECT client,pubkey FROM historical_client_members WHERE day=d EXCEPT SELECT * FROM expected_clients)
        ) AS client_diff)
    ) INTO parity;
    IF NOT parity THEN
        UPDATE historical_effect_days SET revision=revision+1,partial_reason='reconciliation_failed' WHERE day=d;
        RETURN 'mismatch';
    END IF;
    UPDATE historical_effect_days SET sealed_at=clock_timestamp(),stored_count=totals.stored,
        census_count=totals.census,observed_count=totals.observed,revision=revision+1,
        partial_reason=COALESCE(partial_reason,
                      CASE WHEN NOT (stored_covered AND census_covered) THEN 'unverified_admission_scope' END)
        WHERE day=d;
    UPDATE historical_effect_scope SET closed_through=d WHERE singleton;
    RETURN 'sealed';
END $$;

-- Only shadow identities behind an independently sealed day are eligible.
-- Aggregate and completeness records remain independently restorable.
CREATE FUNCTION historical_prune_sealed(d date, batch integer) RETURNS integer
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    removed integer;
    cleaned integer;
    atom_authoritative boolean;
BEGIN
    IF batch NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'invalid historical cleanup batch';
    END IF;
    PERFORM pg_advisory_xact_lock(1760334147, d - date '2000-01-01');
    SELECT b.authoritative INTO atom_authoritative
    FROM historical_effect_days b JOIN historical_effect_scope s ON b.epoch=s.epoch
    WHERE b.day=d AND b.sealed_at IS NOT NULL AND b.evidence_retired_at IS NULL
      AND d<=s.closed_through AND s.prune_sealed
      AND b.authoritative=(s.authority_from IS NOT NULL);
    IF NOT FOUND THEN
        RETURN 0;
    END IF;
    DELETE FROM historical_effects e USING (
        SELECT event_key FROM historical_effects WHERE day=d ORDER BY event_key LIMIT batch
    ) victims WHERE e.event_key=victims.event_key AND e.day=d;
    GET DIAGNOSTICS removed = ROW_COUNT;
    IF removed>0 THEN RETURN removed; END IF;
    DELETE FROM historical_kind_members m USING (
        SELECT kind,pubkey FROM historical_kind_members WHERE day=d ORDER BY kind,pubkey LIMIT batch
    ) victims WHERE (m.day,m.kind,m.pubkey)=(d,victims.kind,victims.pubkey);
    GET DIAGNOSTICS cleaned = ROW_COUNT;
    removed := removed + cleaned;
    DELETE FROM historical_client_members m USING (
        SELECT client,pubkey FROM historical_client_members WHERE day=d ORDER BY client,pubkey LIMIT batch
    ) victims WHERE (m.day,m.client,m.pubkey)=(d,victims.client,victims.pubkey);
    GET DIAGNOSTICS cleaned = ROW_COUNT;
    removed := removed + cleaned;
    IF removed>0 THEN RETURN removed; END IF;
    IF atom_authoritative THEN
        -- Published stats remain in their compatible public tables.
        DELETE FROM historical_attribute_totals a USING (
            SELECT kind,client,proxy,warning,pow FROM historical_attribute_totals WHERE day=d
            ORDER BY kind,client,proxy,warning,pow LIMIT batch
        ) victims WHERE (a.day,a.kind,a.client,a.proxy,a.warning,a.pow)=
                    (d,victims.kind,victims.client,victims.proxy,victims.warning,victims.pow);
        GET DIAGNOSTICS cleaned = ROW_COUNT;
        removed := removed + cleaned;
        DELETE FROM historical_kind_totals k USING (
            SELECT kind FROM historical_kind_totals WHERE day=d ORDER BY kind LIMIT batch
        ) victims WHERE (k.day,k.kind)=(d,victims.kind);
        GET DIAGNOSTICS cleaned = ROW_COUNT;
        removed := removed + cleaned;
    END IF;
    IF removed=0 THEN
        UPDATE historical_effect_days SET evidence_retired_at=clock_timestamp(),revision=revision+1 WHERE day=d;
    END IF;
    RETURN removed;
END $$;

CREATE FUNCTION historical_apply_attributes(id text, d date, v integer, c text, p text, w boolean, f boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    effect historical_effects%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT FROM historical_effect_scope WHERE first_day <= d AND closed_through < d
        AND (authority_from IS NOT NULL OR NOT historical_owns_totals())) THEN
        RETURN false;
    END IF;
    PERFORM historical_lock_day(d);
    PERFORM 1 FROM historical_effect_days WHERE day=d FOR UPDATE;
    UPDATE historical_effects e SET attribute_applied_at=statement_timestamp(),
        attribute_version=v, client=c, proxy=p, warning=w, pow=f
    FROM historical_effect_days b
    WHERE e.event_key=historical_exact_key(id) AND e.day=d AND b.day=d AND b.sealed_at IS NULL
      AND e.stored_at IS NOT NULL AND e.attribute_applied_at IS NULL
    RETURNING e.* INTO effect;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO historical_attribute_totals(day,kind,client,proxy,warning,pow,events)
    VALUES(d,effect.kind,c,p,w,f,1)
    ON CONFLICT (day,kind,client,proxy,warning,pow) DO UPDATE
    SET events=historical_attribute_totals.events+1;
    IF c <> '' THEN
        INSERT INTO historical_client_members(day,client,pubkey) VALUES(d,c,effect.author)
        ON CONFLICT DO NOTHING;
        IF historical_owns_totals() THEN
            INSERT INTO client_author_daily(day,client,pubkey) VALUES(d,c,effect.author)
            ON CONFLICT DO NOTHING;
        END IF;
    END IF;
    IF historical_owns_totals() THEN
        PERFORM historical_publish_attribute_delta(d,effect.kind,c,p,w,f,1);
    END IF;
    UPDATE historical_effect_days SET revision=revision+1 WHERE day=d;
    RETURN true;
END $$;
