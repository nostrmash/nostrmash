-- Run as the database administrator in the target database. The login must
-- already exist and have private credentials, no memberships and no owned
-- schema or tables. This grants access to the bounded, read-only canonical audit.
\set ON_ERROR_STOP on
\if :{?audit_role}
\else
\echo Supply the dedicated audit login with -v audit_role=NAME
SELECT 1/0;
\endif

BEGIN;
SET LOCAL statement_timeout = '2s';
SET LOCAL lock_timeout = '300ms';
SELECT EXISTS (
    SELECT FROM pg_roles r
    WHERE rolname=:'audit_role' AND rolcanlogin AND NOT rolinherit
        AND NOT rolsuper AND NOT rolcreaterole AND NOT rolcreatedb
        AND NOT rolreplication AND NOT rolbypassrls
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member=r.oid)
        AND NOT EXISTS (SELECT FROM pg_database d WHERE d.datdba=r.oid)
        AND NOT EXISTS (SELECT FROM pg_namespace n WHERE n.nspowner=r.oid)
        AND NOT EXISTS (SELECT FROM pg_class c WHERE c.relowner=r.oid)
        AND NOT has_schema_privilege(r.oid,'public','CREATE')
        AND NOT has_parameter_privilege(r.oid,'temp_file_limit','SET')
        AND NOT has_table_privilege(r.oid,'public.events','INSERT,UPDATE,DELETE,TRUNCATE')
        AND NOT has_table_privilege(r.oid,'public.jobs','INSERT,UPDATE,DELETE,TRUNCATE')
) AS dedicated_login \gset
\if :dedicated_login
\else
\echo The audit login is missing or already has ownership, membership, writer or parameter rights
ROLLBACK;
SELECT 1/0;
\endif

SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'audit_role') \gexec
GRANT USAGE ON SCHEMA public TO :"audit_role";
GRANT SELECT (id,pubkey,kind,created_at,first_seen_at,compact_reply,raw_json) ON public.events TO :"audit_role";
GRANT SELECT (event_id) ON public.replaceable_state TO :"audit_role";
GRANT SELECT (child_event_id,parent_event_id,root_event_id) ON public.thread_edges TO :"audit_role";
GRANT SELECT (missing_event_id) ON public.unresolved_thread_references TO :"audit_role";
GRANT SELECT (referenced_event_id) ON public.event_references TO :"audit_role";
GRANT SELECT (parent_event_id,root_event_id) ON public.comment_edges TO :"audit_role";
GRANT SELECT (tag_name,value) ON public.event_tags TO :"audit_role";
GRANT SELECT (event_id) ON public.creator_age_replay_targets TO :"audit_role";
GRANT SELECT (source_id) ON public.creator_age_archived_contributions TO :"audit_role";
GRANT SELECT (event_id) ON public.creator_event_milestones, public.creator_post_age_series TO :"audit_role";
GRANT SELECT (source_event_id) ON public.reply_count_contributions TO :"audit_role";
GRANT SELECT (pubkey,time_joined) ON public.profile_public_stats TO :"audit_role";
GRANT SELECT (tag_name,target_value) ON public.report_targets TO :"audit_role";
GRANT SELECT (target_event_id) ON public.deletion_events TO :"audit_role";
GRANT SELECT (target_type,target_value) ON public.event_labels TO :"audit_role";
GRANT SELECT (event_id) ON public.zap_receipts TO :"audit_role";
GRANT SELECT (idempotency_key,status) ON public.jobs TO :"audit_role";
GRANT SELECT (event_id) ON public.pending_meilisearch_syncs TO :"audit_role";
GRANT SELECT (event_id) ON public.applied_stat_deltas TO :"audit_role";

-- These relations are additive, so the same provisioning script can still
-- be used against older audit-compatible schemas.
SELECT format('GRANT SELECT (%s) ON public.%I TO %I', columns, relation, :'audit_role')
FROM (VALUES
    ('lifecycle_policy_state', 'singleton,active_generation,proposed_generation'),
    ('lifecycle_policy_generations', 'generation,digest,effective_policy'),
    ('lifecycle_evidence_owners', 'owner,public_key,current_receipt_id,revision_floor,key_epoch'),
    ('lifecycle_evidence_receipts', 'id,owner,generation,policy_digest,revision,key_epoch,cutoff,valid_until,public_key'),
    ('lifecycle_evidence_pins', 'receipt_id,event_key'),
    ('lifecycle_reference_reservations', 'event_id'),
    ('historical_effects', 'event_key,stored_at'),
    ('historical_effect_scope', 'authority_from,prune_sealed')
) AS grants(relation,columns)
WHERE to_regclass(format('public.%I',relation)) IS NOT NULL
\gexec
SELECT format('GRANT SELECT (canonical_closed_before) ON public.lifecycle_policy_state TO %I', :'audit_role')
WHERE EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('public.lifecycle_policy_state')
    AND attname='canonical_closed_before' AND NOT attisdropped)
\gexec
SELECT format('GRANT SELECT (active_digest) ON public.lifecycle_policy_state TO %I', :'audit_role')
WHERE EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('public.lifecycle_policy_state')
    AND attname='active_digest' AND NOT attisdropped)
\gexec

SELECT format('GRANT USAGE ON SCHEMA lifecycle_expiry TO %I', :'audit_role')
WHERE to_regclass('lifecycle_expiry.unobserved_references') IS NOT NULL
\gexec
SELECT format('GRANT SELECT (event_id) ON lifecycle_expiry.unobserved_references TO %I', :'audit_role')
WHERE to_regclass('lifecycle_expiry.unobserved_references') IS NOT NULL
\gexec

SELECT format('ALTER ROLE %I IN DATABASE %I SET %s', :'audit_role', current_database(), setting)
FROM (VALUES ('temp_file_limit=0'), ('default_transaction_read_only=on'), ('search_path=pg_catalog,public')) AS config(setting) \gexec
COMMIT;
