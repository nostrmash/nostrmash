-- Run as the database administrator in the target database. The login must
-- already exist and have private credentials, no memberships and no owned
-- schema or tables. This grants access to the schema-175 canonical audit only.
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
GRANT SELECT (id,kind,created_at,first_seen_at,compact_reply,raw_json) ON public.events TO :"audit_role";
GRANT SELECT (event_id) ON public.replaceable_state TO :"audit_role";
GRANT SELECT (child_event_id,parent_event_id,root_event_id) ON public.thread_edges TO :"audit_role";
GRANT SELECT (missing_event_id) ON public.unresolved_thread_references TO :"audit_role";
GRANT SELECT (referenced_event_id) ON public.event_references TO :"audit_role";
GRANT SELECT (parent_event_id,root_event_id) ON public.comment_edges TO :"audit_role";
GRANT SELECT (tag_name,value) ON public.event_tags TO :"audit_role";
GRANT SELECT (event_id) ON public.creator_age_replay_targets TO :"audit_role";
GRANT SELECT (source_id) ON public.creator_age_archived_contributions TO :"audit_role";
GRANT SELECT (tag_name,target_value) ON public.report_targets TO :"audit_role";
GRANT SELECT (target_event_id) ON public.deletion_events TO :"audit_role";
GRANT SELECT (target_type,target_value) ON public.event_labels TO :"audit_role";
GRANT SELECT (event_id) ON public.zap_receipts TO :"audit_role";
GRANT SELECT (idempotency_key,status) ON public.jobs TO :"audit_role";
GRANT SELECT (event_id) ON public.pending_meilisearch_syncs TO :"audit_role";
GRANT SELECT (event_id) ON public.applied_stat_deltas TO :"audit_role";

SELECT format('ALTER ROLE %I IN DATABASE %I SET %s', :'audit_role', current_database(), setting)
FROM (VALUES ('temp_file_limit=0'), ('default_transaction_read_only=on'), ('search_path=pg_catalog,public')) AS config(setting) \gexec
COMMIT;
