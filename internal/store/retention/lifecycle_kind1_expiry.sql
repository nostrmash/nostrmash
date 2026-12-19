\set ON_ERROR_STOP on
-- Install under the database owner after migration 176 and the review of the
-- destructive canary. The expirer receives only the right to spend a staged ticket.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='nostrmash_lifecycle_expirer' AND rolcanlogin
        AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member=pg_roles.oid))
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
    CHECK ((consumed_at IS NULL) = (deleted IS NULL))
);

-- The same dependency selector powers the read-only preview and this write.
CREATE FUNCTION lifecycle_expiry.apply_kind1_ticket(ticket_id uuid)
RETURNS TABLE (deleted bigint, frontier bigint, wal_bytes bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp SET timezone = 'UTC' AS $$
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
        OR NOT EXISTS (SELECT FROM public.historical_effect_scope WHERE authority_from IS NOT NULL AND NOT prune_sealed) THEN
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
        public.creator_age_archived_contributions, public.report_targets, public.deletion_events,
        public.event_labels, public.zap_receipts, public.jobs, public.pending_meilisearch_syncs,
        public.applied_stat_deltas IN SHARE MODE NOWAIT;
    PERFORM e.id FROM public.events e WHERE e.id=ANY(exact_ids) FOR UPDATE NOWAIT;
    WITH cohort AS MATERIALIZED (
        SELECT e.id, e.created_at, e.first_seen_at, e.compact_reply, pg_column_size(e.raw_json) AS bytes,
            (e.raw_json->'tags') IS DISTINCT FROM '[]'::jsonb AS has_tags,
            coalesce((e.raw_json->'tags') @> '[["-"]]'::jsonb,false) AS protected_event
        FROM public.events e
        WHERE e.id=ANY(exact_ids) AND e.kind=1 AND e.first_seen_at<age_cutoff AND e.created_at<extract(epoch FROM age_cutoff)
            AND encode(sha256(convert_to(e.raw_json::text,'UTF8')),'hex')=(ticket.payload_sha256_by_id->>e.id)
    ), reviewed AS MATERIALIZED (
        SELECT s.id,s.first_seen_at,s.created_at,s.bytes,s.has_tags,
            EXISTS (SELECT FROM public.lifecycle_reference_reservations p WHERE p.event_id=s.id OFFSET 0)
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
    frontier := greatest(state_frontier, floor(extract(epoch FROM age_cutoff))::bigint);
    UPDATE public.lifecycle_policy_state SET canonical_closed_before=frontier WHERE singleton;
    wal_bytes := pg_wal_lsn_diff(pg_current_wal_insert_lsn(),initial_lsn)::bigint;
    IF wal_bytes >= ticket.max_wal_bytes THEN
        RAISE EXCEPTION 'the page exceeded its WAL reservation';
    END IF;
    UPDATE lifecycle_expiry.kind1_tickets t SET consumed_at=clock_timestamp(), deleted=apply_kind1_ticket.deleted,
        final_wal_bytes=wal_bytes WHERE t.id=ticket_id;
    RETURN NEXT;
END $$;

REVOKE ALL ON FUNCTION lifecycle_expiry.apply_kind1_ticket(uuid) FROM PUBLIC;
GRANT USAGE ON SCHEMA lifecycle_expiry TO nostrmash_lifecycle_expirer;
GRANT EXECUTE ON FUNCTION lifecycle_expiry.apply_kind1_ticket(uuid) TO nostrmash_lifecycle_expirer;
ALTER ROLE nostrmash_lifecycle_expirer SET temp_file_limit = 0;
ALTER ROLE nostrmash_lifecycle_expirer SET statement_timeout = '2s';
ALTER ROLE nostrmash_lifecycle_expirer SET lock_timeout = '150ms';
COMMIT;
