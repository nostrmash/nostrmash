\set ON_ERROR_STOP on
-- The producer credential is provisioned privately before this owner step.
-- Registration grants only that identity's exact-event reserve and release.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SELECT set_config('nostrmash.custody.producer_login', :'producer_login',true) AS producer_login
\gset

DO $$
DECLARE
    producer name := current_setting('nostrmash.custody.producer_login');
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles p WHERE p.rolname=producer AND p.rolcanlogin AND NOT (
            p.rolsuper OR p.rolcreaterole OR p.rolcreatedb OR p.rolreplication OR p.rolbypassrls OR p.rolinherit)
            AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member=p.oid OR m.roleid=p.oid))
        OR has_table_privilege(producer,'public.events','SELECT,INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege(producer,'public.lifecycle_policy_state','UPDATE')
        OR has_table_privilege(producer,'lifecycle_expiry.producer_logins','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_function_privilege(producer,'lifecycle_expiry.apply_kind1_ticket(uuid)','EXECUTE')
        OR has_function_privilege(producer,'lifecycle_expiry.reserve_report_source(bigint,text,text)','EXECUTE') THEN
        RAISE EXCEPTION 'reference custody requires a restricted and dedicated producer login';
    END IF;
END $$;

INSERT INTO lifecycle_expiry.producer_logins(login,evidence_owner) VALUES (:'producer_login', :'evidence_owner');
GRANT USAGE ON SCHEMA lifecycle_expiry TO :"producer_login";
GRANT EXECUTE ON FUNCTION lifecycle_expiry.reserve_producer_reference(bigint,text,bytea,text),
    lifecycle_expiry.release_producer_reference(bigint,text,bigint,bytea),
    lifecycle_expiry.producer_reference_page(bigint,integer) TO :"producer_login";
ALTER ROLE :"producer_login" SET statement_timeout = '2s';
ALTER ROLE :"producer_login" SET lock_timeout = '150ms';
COMMIT;
