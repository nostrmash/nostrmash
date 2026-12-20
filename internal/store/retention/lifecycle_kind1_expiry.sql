\set ON_ERROR_STOP on
-- Install under the database owner after migration 176. Stage the dedicated
-- role as NOLOGIN with an empty ticket table. Enabling sign-in and issuing a
-- destructive ticket are separate production operations.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='nostrmash_lifecycle_expirer'
        AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls OR rolinherit)
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member=pg_roles.oid OR m.roleid=pg_roles.oid)
        AND NOT EXISTS (SELECT FROM pg_database d WHERE d.datdba=pg_roles.oid)
        AND NOT EXISTS (SELECT FROM pg_namespace n WHERE n.nspowner=pg_roles.oid)
        AND NOT EXISTS (SELECT FROM pg_class c WHERE c.relowner=pg_roles.oid))
        OR has_table_privilege('nostrmash_lifecycle_expirer','public.events','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege('nostrmash_lifecycle_expirer','public.lifecycle_policy_state','UPDATE') THEN
        RAISE EXCEPTION 'a restricted expiry login must be provisioned first';
    END IF;
END $$;

CREATE SCHEMA lifecycle_expiry;
REVOKE ALL ON SCHEMA lifecycle_expiry FROM PUBLIC;

CREATE TABLE lifecycle_expiry.kind1_tickets (
    id uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 0),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    as_of timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    expected_frontier bigint NOT NULL CHECK (expected_frontier >= 0),
    signed_backup_sha256 text NOT NULL CHECK (signed_backup_sha256 ~ '^[0-9a-f]{64}$'),
    payload_sha256_by_id jsonb NOT NULL CHECK (jsonb_typeof(payload_sha256_by_id) = 'object'),
    evidence_receipts bigint[] NOT NULL CHECK (cardinality(evidence_receipts) = 4),
    max_payload_bytes bigint NOT NULL CHECK (max_payload_bytes > 0),
    max_wal_bytes bigint NOT NULL CHECK (max_wal_bytes > 0),
    consumed_at timestamptz,
    deleted bigint,
    final_wal_bytes bigint,
    failure_state text,
    failure_reason text,
    CHECK ((consumed_at IS NULL) = (deleted IS NULL))
);

-- Each external system uses its own provisioned login. Only the owner writes
-- this registry. Membership or SET ROLE cannot replace the original login.
CREATE TABLE lifecycle_expiry.producer_logins (
    login name PRIMARY KEY,
    evidence_owner text NOT NULL UNIQUE REFERENCES public.lifecycle_evidence_owners(owner)
);

-- External producers can reference exact signed IDs before trusted acquisition
-- sees them. Share the existing receipt sequence and budgets. Locally present
-- sources still receive the restrictive canonical foreign key.
CREATE TABLE lifecycle_expiry.unobserved_references (
    id bigint PRIMARY KEY DEFAULT nextval('public.lifecycle_reference_reservations_id_seq'),
    owner text NOT NULL REFERENCES public.lifecycle_evidence_owners(owner),
    reference_key bytea NOT NULL CHECK (octet_length(reference_key)=32),
    event_id text NOT NULL CHECK (event_id ~ '^[0-9a-f]{64}$'),
    UNIQUE (owner,reference_key)
);
CREATE INDEX unobserved_references_event ON lifecycle_expiry.unobserved_references(event_id);

CREATE FUNCTION lifecycle_expiry.lock_reference_budget(expected_generation bigint, expected_digest text)
RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE
    held integer;
BEGIN
    IF expected_generation IS NULL OR expected_generation <= 0 THEN
        RAISE EXCEPTION 'reference custody requires a positive serving generation';
    END IF;
    SELECT s.reference_count INTO STRICT held FROM public.lifecycle_policy_state s
        WHERE s.singleton AND s.active_generation=expected_generation AND s.active_digest=expected_digest FOR UPDATE NOWAIT;
    RETURN held;
END $$;

CREATE FUNCTION lifecycle_expiry.reserve_source(expected_generation bigint, expected_digest text,
    producer text, source_key bytea, source_id text)
RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE
    total_references integer;
    owner_limit integer;
    owner_used integer;
    signed_pins integer;
    existing_id bigint;
    existing_event text;
BEGIN
    IF producer IS NULL OR source_key IS NULL OR octet_length(source_key)<>32
        OR source_id IS NULL OR source_id !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'reference custody requires an exact source and registered producer';
    END IF;
    total_references := lifecycle_expiry.lock_reference_budget(expected_generation, expected_digest);
    SELECT r.id,r.event_id INTO existing_id,existing_event FROM (
        SELECT id,event_id FROM public.lifecycle_reference_reservations WHERE owner=producer AND reference_key=source_key
        UNION ALL
        SELECT id,event_id FROM lifecycle_expiry.unobserved_references WHERE owner=producer AND reference_key=source_key
    ) r;
    IF FOUND THEN
        IF existing_event<>source_id THEN
            RAISE EXCEPTION 'reference key is already associated with a different source';
        END IF;
        RETURN existing_id;
    END IF;
    SELECT o.pin_limit,o.reference_count+coalesce(r.pin_count,0) INTO STRICT owner_limit,owner_used
        FROM public.lifecycle_evidence_owners o LEFT JOIN public.lifecycle_evidence_receipts r ON r.id=o.current_receipt_id
        WHERE o.owner=producer FOR UPDATE OF o;
    SELECT coalesce(sum(r.pin_count),0) INTO signed_pins
        FROM public.lifecycle_evidence_owners o JOIN public.lifecycle_evidence_receipts r ON r.id=o.current_receipt_id;
    IF owner_used>=owner_limit OR total_references+signed_pins>=120000 THEN
        RAISE EXCEPTION 'reference custody reservation is full';
    END IF;
    IF EXISTS (SELECT FROM public.events WHERE id=source_id) THEN
        INSERT INTO public.lifecycle_reference_reservations(owner,reference_key,event_id)
            VALUES (producer,source_key,source_id) RETURNING id INTO existing_id;
    ELSE
        INSERT INTO lifecycle_expiry.unobserved_references(owner,reference_key,event_id)
            VALUES (producer,source_key,source_id) RETURNING id INTO existing_id;
    END IF;
    UPDATE public.lifecycle_evidence_owners SET reference_count=reference_count+1 WHERE owner=producer;
    UPDATE public.lifecycle_policy_state SET reference_count=reference_count+1 WHERE singleton;
    RETURN existing_id;
END $$;

-- The exclusive scope is bound before the projector requests its shared
-- serving lock. The report proof and target projection commit together.
CREATE FUNCTION lifecycle_expiry.reserve_report_source(expected_generation bigint, expected_digest text, report_id text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM public.events e WHERE e.id=report_id AND e.kind=1984 AND length(e.sig)=128) THEN
        RAISE EXCEPTION 'report custody requires a canonical signed report';
    END IF;
    PERFORM lifecycle_expiry.reserve_source(expected_generation,expected_digest,'enforcement',
        sha256(convert_to('nostrmash/report-proof/v1/' || report_id,'UTF8')),report_id);
END $$;

CREATE FUNCTION lifecycle_expiry.reserve_producer_reference(expected_generation bigint, expected_digest text,
    source_key bytea, source_id text)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE
    producer text;
BEGIN
    SELECT evidence_owner INTO STRICT producer FROM lifecycle_expiry.producer_logins WHERE login=session_user;
    RETURN lifecycle_expiry.reserve_source(expected_generation,expected_digest,producer,source_key,source_id);
END $$;

CREATE FUNCTION lifecycle_expiry.release_producer_reference(expected_generation bigint, expected_digest text,
    receipt bigint, source_key bytea)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE
    producer text;
BEGIN
    SELECT evidence_owner INTO STRICT producer FROM lifecycle_expiry.producer_logins WHERE login=session_user;
    PERFORM lifecycle_expiry.lock_reference_budget(expected_generation,expected_digest);
    DELETE FROM public.lifecycle_reference_reservations r WHERE r.owner=producer AND r.id=receipt AND r.reference_key=source_key;
    IF NOT FOUND THEN
        DELETE FROM lifecycle_expiry.unobserved_references r WHERE r.owner=producer AND r.id=receipt AND r.reference_key=source_key;
    END IF;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    UPDATE public.lifecycle_evidence_owners SET reference_count=reference_count-1 WHERE owner=producer;
    UPDATE public.lifecycle_policy_state SET reference_count=reference_count-1 WHERE singleton;
    RETURN true;
END $$;

-- A producer can reconcile an interrupted remote reservation without a
-- privileged reader or a second durable copy of the receipt on its side.
CREATE FUNCTION lifecycle_expiry.producer_reference_page(after_receipt bigint, page_size integer)
RETURNS TABLE (receipt bigint, reference_key bytea, event_id text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE
    producer text;
BEGIN
    IF after_receipt IS NULL OR after_receipt<0 OR page_size IS NULL OR page_size NOT BETWEEN 1 AND 128 THEN
        RAISE EXCEPTION 'a bounded producer reconciliation page is required';
    END IF;
    SELECT evidence_owner INTO STRICT producer FROM lifecycle_expiry.producer_logins WHERE login=session_user;
    RETURN QUERY SELECT r.id,r.reference_key,r.event_id FROM (
        (SELECT a.id,a.reference_key,a.event_id FROM public.lifecycle_reference_reservations a
            WHERE a.owner=producer AND a.id>after_receipt ORDER BY a.id LIMIT page_size)
        UNION ALL
        (SELECT b.id,b.reference_key,b.event_id FROM lifecycle_expiry.unobserved_references b
            WHERE b.owner=producer AND b.id>after_receipt ORDER BY b.id LIMIT page_size)
    ) r ORDER BY r.id LIMIT page_size;
END $$;

-- The same dependency selector powers the read-only preview and this write.
CREATE FUNCTION lifecycle_expiry.expire_kind1_page(ticket_id uuid)
RETURNS TABLE (deleted bigint, frontier bigint, wal_bytes bigint)
LANGUAGE plpgsql SET search_path = pg_catalog, public, pg_temp SET timezone = 'UTC' AS $$
DECLARE
    ticket lifecycle_expiry.kind1_tickets%ROWTYPE;
    policy jsonb;
    active_generation bigint;
    active_digest text;
    state_frontier bigint;
    age_cutoff timestamptz;
    exact_ids text[];
    receipt_ids bigint[];
    rows_found bigint;
    unprotected boolean;
    payload_bytes bigint;
    initial_lsn pg_lsn;
BEGIN
    initial_lsn := pg_current_wal_insert_lsn();
    SELECT * INTO STRICT ticket FROM lifecycle_expiry.kind1_tickets WHERE id=ticket_id FOR UPDATE NOWAIT;
    IF ticket.consumed_at IS NOT NULL OR ticket.as_of > statement_timestamp()
        OR ticket.max_payload_bytes > 1048576 OR ticket.max_wal_bytes > 536870912
        OR ticket.expires_at <= clock_timestamp()
        OR ticket.expires_at > statement_timestamp() + interval '5 minutes'
        OR current_setting('temp_file_limit') <> '0' THEN
        RAISE EXCEPTION 'the exact ticket must be current, unused and spill-free';
    END IF;
    age_cutoff := ticket.as_of - interval '90 days';
    SELECT array_agg(entry.key ORDER BY entry.key) INTO exact_ids FROM jsonb_each(ticket.payload_sha256_by_id) entry
    WHERE entry.key ~ '^[0-9a-f]{64}$' AND jsonb_typeof(entry.value)='string' AND (entry.value #>> '{}') ~ '^[0-9a-f]{64}$';
    IF coalesce(cardinality(exact_ids),0) NOT BETWEEN 1 AND 32
        OR cardinality(exact_ids) <> (SELECT count(*) FROM jsonb_object_keys(ticket.payload_sha256_by_id)) THEN
        RAISE EXCEPTION 'the ticket requires one to thirty-two exact signed payload hashes';
    END IF;

    -- This is the same lock used by serving writers, historical ownership,
    -- signed inventories and exact producer references. It waits for none.
    SELECT s.active_generation,s.active_digest,s.canonical_closed_before
        INTO STRICT active_generation,active_digest,state_frontier FROM public.lifecycle_policy_state s
        WHERE singleton FOR UPDATE NOWAIT;
    SELECT a.manifest INTO STRICT policy FROM public.lifecycle_claim_canonical_write() a;
    IF active_generation <> ticket.generation OR active_digest IS DISTINCT FROM ticket.digest OR state_frontier <> ticket.expected_frontier
        OR policy->>'preset' IS DISTINCT FROM 'balanced'
        OR policy->'retention'->'canonical_background'->>'mode' IS DISTINCT FROM 'finite'
        OR policy->'retention'->'canonical_background'->>'days' IS DISTINCT FROM '90'
        OR NOT EXISTS (SELECT FROM public.historical_effect_scope WHERE authority_from <= current_date AND NOT prune_sealed) THEN
        RAISE EXCEPTION 'the reviewed live authority, 90-day policy and historical ownership are required';
    END IF;
    SELECT array_agg(r.id ORDER BY r.id) INTO receipt_ids FROM public.lifecycle_evidence_owners o
        JOIN public.lifecycle_evidence_receipts r ON r.owner=o.owner AND r.id=o.current_receipt_id
        WHERE r.generation=active_generation AND r.policy_digest=active_digest AND r.revision=o.revision_floor
            AND r.key_epoch=o.key_epoch AND r.public_key=o.public_key
            AND r.cutoff>=age_cutoff AND r.valid_until > clock_timestamp()+interval '2 seconds';
    IF coalesce(cardinality(receipt_ids),0) <> 4 OR receipt_ids IS DISTINCT FROM
        ARRAY(SELECT unnest(ticket.evidence_receipts) ORDER BY 1) THEN
        RAISE EXCEPTION 'the four current authenticated evidence receipts must match the ticket';
    END IF;

    -- Older writers can still add dependencies outside the shared generation
    -- path. Keep their affected tables stable for the bounded final recheck.
    LOCK TABLE public.thread_edges, public.unresolved_thread_references, public.event_references,
        public.comment_edges, public.event_tags, public.creator_age_replay_targets,
        public.creator_age_archived_contributions, public.creator_event_milestones, public.creator_post_age_series,
        public.reply_count_contributions, public.profile_public_stats, public.report_targets, public.deletion_events,
        public.event_labels, public.zap_receipts, public.jobs, public.pending_meilisearch_syncs,
        public.applied_stat_deltas IN SHARE MODE NOWAIT;
    PERFORM e.id FROM public.events e WHERE e.id=ANY(exact_ids) FOR UPDATE NOWAIT;
    WITH cohort AS MATERIALIZED (
        SELECT e.id, e.pubkey, e.created_at, e.first_seen_at, e.compact_reply, octet_length(convert_to(e.raw_json::text,'UTF8')) AS bytes,
            (e.raw_json->'tags') IS DISTINCT FROM '[]'::jsonb AS has_tags,
            coalesce((e.raw_json->'tags') @> '[["-"]]'::jsonb,false) AS protected_event
        FROM public.events e
        WHERE e.id=ANY(exact_ids) AND e.kind=1 AND e.first_seen_at<age_cutoff AND e.created_at<extract(epoch FROM age_cutoff)
            AND encode(sha256(convert_to(e.raw_json::text,'UTF8')),'hex')=(ticket.payload_sha256_by_id->>e.id)
    ), reviewed AS MATERIALIZED (
        SELECT s.id,s.first_seen_at,s.created_at,s.bytes,s.has_tags,
            EXISTS (SELECT FROM public.lifecycle_reference_reservations p WHERE p.event_id=s.id OFFSET 0)
            OR EXISTS (SELECT FROM lifecycle_expiry.unobserved_references p WHERE p.event_id=s.id OFFSET 0)
            OR EXISTS (SELECT FROM public.lifecycle_evidence_pins p WHERE p.receipt_id=ANY(receipt_ids) AND p.event_key=decode(s.id,'hex'))
        /* KIND1_SHARED_DEPENDENCIES */
    )
    SELECT count(*),coalesce(sum(bytes),0),coalesce(bool_and(NOT (has_tags OR pinned OR current_winner OR conversation
        OR creator OR enforcement OR financial OR pending OR historical)),false)
        INTO rows_found,payload_bytes,unprotected FROM reviewed;
    IF rows_found<>cardinality(exact_ids) OR NOT unprotected OR payload_bytes>ticket.max_payload_bytes
        OR ticket.expires_at<=clock_timestamp() THEN
        RAISE EXCEPTION 'the exact aged page or its custody, protection, or budget changed';
    END IF;

    DELETE FROM public.events e WHERE e.id=ANY(exact_ids) AND e.kind=1;
    GET DIAGNOSTICS deleted = ROW_COUNT;
    IF deleted<>cardinality(exact_ids) THEN
        RAISE EXCEPTION 'the exact expiry page did not settle';
    END IF;
    -- Authored times are integral seconds and serving withholds strictly
    -- below the frontier. Include the last second of a fractional cutoff.
    frontier := greatest(state_frontier, ceil(extract(epoch FROM age_cutoff))::bigint);
    UPDATE public.lifecycle_policy_state SET canonical_closed_before=frontier WHERE singleton;
    wal_bytes := pg_wal_lsn_diff(pg_current_wal_insert_lsn(),initial_lsn)::bigint;
    IF ticket.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'the ticket expired during settlement';
    END IF;
    IF wal_bytes >= ticket.max_wal_bytes THEN
        RAISE EXCEPTION 'the page exceeded its WAL reservation';
    END IF;
    UPDATE lifecycle_expiry.kind1_tickets t SET consumed_at=clock_timestamp(), deleted=expire_kind1_page.deleted,
        final_wal_bytes=wal_bytes WHERE t.id=ticket_id;
    RETURN NEXT;
END $$;

-- Run the destructive work in an exception block so a refused page rolls
-- back its writes while spending the ticket. An autocommit operator records
-- that result even for a caught query cancellation. An uncertain connection
-- exit still requires inspection before any new authorization.
CREATE FUNCTION lifecycle_expiry.apply_kind1_ticket(ticket_id uuid)
RETURNS TABLE (deleted bigint, frontier bigint, wal_bytes bigint, refusal text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
DECLARE
    held_frontier bigint;
    initial_lsn pg_lsn;
    reason text;
    failure text;
BEGIN
    SELECT t.expected_frontier INTO STRICT held_frontier FROM lifecycle_expiry.kind1_tickets t
        WHERE t.id=ticket_id AND t.consumed_at IS NULL AND t.expires_at>clock_timestamp() FOR UPDATE NOWAIT;
    initial_lsn := pg_current_wal_insert_lsn();
    BEGIN
        RETURN QUERY SELECT p.deleted,p.frontier,p.wal_bytes,NULL::text FROM lifecycle_expiry.expire_kind1_page(ticket_id) p;
    EXCEPTION WHEN query_canceled OR OTHERS THEN
        GET STACKED DIAGNOSTICS reason=MESSAGE_TEXT, failure=RETURNED_SQLSTATE;
        wal_bytes := pg_wal_lsn_diff(pg_current_wal_insert_lsn(),initial_lsn)::bigint;
        UPDATE lifecycle_expiry.kind1_tickets t SET consumed_at=clock_timestamp(), deleted=0,
            final_wal_bytes=wal_bytes, failure_state=failure, failure_reason=reason WHERE t.id=ticket_id;
        deleted := 0;
        frontier := held_frontier;
        refusal := reason;
        RETURN NEXT;
    END;
END $$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA lifecycle_expiry FROM PUBLIC;
GRANT USAGE ON SCHEMA lifecycle_expiry TO nostrmash_lifecycle_expirer;
GRANT EXECUTE ON FUNCTION lifecycle_expiry.apply_kind1_ticket(uuid) TO nostrmash_lifecycle_expirer;
GRANT USAGE ON SCHEMA lifecycle_expiry TO :"report_writer";
GRANT EXECUTE ON FUNCTION lifecycle_expiry.reserve_report_source(bigint,text,text) TO :"report_writer";
ALTER ROLE nostrmash_lifecycle_expirer SET temp_file_limit = 0;
ALTER ROLE nostrmash_lifecycle_expirer SET statement_timeout = '2s';
ALTER ROLE nostrmash_lifecycle_expirer SET lock_timeout = '150ms';
ALTER ROLE nostrmash_lifecycle_expirer SET idle_in_transaction_session_timeout = '3s';
ALTER ROLE nostrmash_lifecycle_expirer CONNECTION LIMIT 1;
COMMIT;
