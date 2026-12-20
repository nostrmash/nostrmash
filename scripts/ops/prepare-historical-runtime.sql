\set ON_ERROR_STOP on
-- Run as the migration owner after installing 176 while its scope is empty.
-- Provision the new role and its private credential separately with NOLOGIN.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
SELECT set_config('nostrmash.history.old_login', :'old_login', true) AS old_login,
       set_config('nostrmash.history.writer_login', :'writer_login', true) AS writer_login
\gset

DO $$
DECLARE
    old_login text := current_setting('nostrmash.history.old_login');
    writer_login text := current_setting('nostrmash.history.writer_login');
    old_oid oid;
    writer_oid oid;
    permission record;
BEGIN
    IF old_login = writer_login OR EXISTS (SELECT FROM public.historical_effect_scope) THEN
        RAISE EXCEPTION 'a new isolated runtime principal and empty historical scope are required';
    END IF;
    SELECT oid INTO STRICT old_oid FROM pg_roles WHERE rolname=old_login AND rolcanlogin
        AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls OR rolinherit);
    SELECT oid INTO STRICT writer_oid FROM pg_roles WHERE rolname=writer_login AND NOT rolcanlogin AND rolconnlimit=80
        AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls OR rolinherit);
    IF EXISTS (SELECT FROM pg_auth_members WHERE roleid IN (old_oid, writer_oid) OR member IN (old_oid, writer_oid)) THEN
        RAISE EXCEPTION 'historical runtime credentials cannot use shared role membership';
    END IF;

    EXECUTE format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO %I', current_database(), writer_login);
    EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', writer_login);
    FOR permission IN
        SELECT c.relname AS name, c.relkind='S' AS is_sequence, a.privilege_type
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN LATERAL aclexplode(c.relacl) a
        WHERE n.nspname='public' AND a.grantee=old_oid AND NOT a.is_grantable
            AND ((c.relkind IN ('r','p','v','m','f') AND a.privilege_type IN ('SELECT','INSERT','UPDATE','DELETE'))
              OR (c.relkind='S' AND a.privilege_type IN ('USAGE','SELECT')))
    LOOP
        EXECUTE format('GRANT %s ON %s public.%I TO %I', permission.privilege_type,
            CASE WHEN permission.is_sequence THEN 'SEQUENCE' ELSE 'TABLE' END, permission.name, writer_login);
    END LOOP;
    FOR permission IN
        SELECT p.proname, pg_get_function_identity_arguments(p.oid) AS arguments
        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        CROSS JOIN LATERAL aclexplode(p.proacl) a
        WHERE n.nspname='public' AND p.prokind='f' AND a.grantee=old_oid AND NOT a.is_grantable
            AND p.proname NOT IN ('historical_open_day','historical_seal_next','historical_prune_sealed',
                'lifecycle_bind_active_writer','require_active_lifecycle_writer')
    LOOP
        EXECUTE format('GRANT EXECUTE ON FUNCTION public.%I(%s) TO %I', permission.proname, permission.arguments, writer_login);
    END LOOP;

    -- The public-schema grant loop cannot copy this scoped report writer.
    IF to_regnamespace('lifecycle_expiry') IS NOT NULL AND
       has_function_privilege(old_login,to_regprocedure('lifecycle_expiry.reserve_report_source(bigint,text,text)'),'EXECUTE') THEN
        EXECUTE format('GRANT USAGE ON SCHEMA lifecycle_expiry TO %I',writer_login);
        EXECUTE format('GRANT EXECUTE ON FUNCTION lifecycle_expiry.reserve_report_source(bigint,text,text) TO %I',writer_login);
    END IF;
    IF NOT has_function_privilege(writer_login,'public.lifecycle_claim_canonical_write()','EXECUTE')
        OR NOT has_table_privilege(writer_login,'public.events','SELECT')
        OR NOT has_table_privilege(writer_login,'public.events','INSERT')
        OR NOT has_table_privilege(writer_login,'public.historical_effects','INSERT')
        OR has_table_privilege(writer_login,'public.lifecycle_policy_state','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege(writer_login,'public.lifecycle_evidence_owners','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege(writer_login,'public.lifecycle_reference_reservations','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege(writer_login,'public.schema_migrations_audit','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_function_privilege(writer_login,'public.lifecycle_bind_active_writer(bigint,text)','EXECUTE') THEN
        RAISE EXCEPTION 'the new runtime principal has an incorrect serving or authority boundary';
    END IF;
END $$;

ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO :"writer_login";
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO :"writer_login";
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO :"writer_login";
COMMIT;
