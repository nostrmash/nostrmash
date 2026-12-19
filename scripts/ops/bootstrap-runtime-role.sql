\set ON_ERROR_STOP on
BEGIN;

-- Run in the application database as the role that owns the migrations.
-- Set the password separately with psql's \password command.
DO $bootstrap$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'nostrmash_runtime') THEN
        CREATE ROLE nostrmash_runtime LOGIN
            NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT
            CONNECTION LIMIT 80;
    END IF;
    IF EXISTS (
        SELECT FROM pg_roles
        WHERE rolname = 'nostrmash_runtime'
          AND (NOT rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
               OR rolreplication OR rolbypassrls OR rolinherit OR rolconnlimit <> 80)
    ) OR EXISTS (
        SELECT FROM pg_auth_members
        WHERE member = 'nostrmash_runtime'::regrole
    ) THEN
        RAISE EXCEPTION 'nostrmash_runtime exists with incompatible privileges';
    END IF;
END
$bootstrap$;

SELECT format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO nostrmash_runtime', current_database())
\gexec
GRANT USAGE ON SCHEMA public TO nostrmash_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO nostrmash_runtime;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO nostrmash_runtime;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO nostrmash_runtime;
REVOKE INSERT, UPDATE, DELETE ON TABLE public.schema_migrations_audit FROM nostrmash_runtime;
DO $$
DECLARE relation_name text;
BEGIN
    FOREACH relation_name IN ARRAY ARRAY[
        'lifecycle_policy_state', 'lifecycle_policy_generations', 'lifecycle_evidence_owners',
        'lifecycle_evidence_receipts', 'lifecycle_evidence_pins', 'lifecycle_evidence_current_pins',
        'lifecycle_reference_reservations'
    ] LOOP
        IF to_regclass(format('public.%I', relation_name)) IS NOT NULL THEN
            EXECUTE format('REVOKE INSERT, UPDATE, DELETE ON public.%I FROM nostrmash_runtime', relation_name);
        END IF;
    END LOOP;
    FOREACH relation_name IN ARRAY ARRAY['lifecycle_evidence_receipts_id_seq', 'lifecycle_reference_reservations_id_seq'] LOOP
        IF to_regclass(format('public.%I', relation_name)) IS NOT NULL THEN
            EXECUTE format('REVOKE ALL ON SEQUENCE public.%I FROM nostrmash_runtime', relation_name);
        END IF;
    END LOOP;
    IF to_regprocedure('public.lifecycle_bind_active_writer(bigint,text)') IS NOT NULL THEN
        REVOKE ALL ON FUNCTION public.lifecycle_bind_active_writer(bigint,text),
            public.require_active_lifecycle_writer() FROM nostrmash_runtime;
    END IF;
    IF to_regclass('public.confirmed_reply_patterns') IS NOT NULL THEN
        REVOKE ALL ON public.confirmed_reply_patterns FROM nostrmash_runtime;
        GRANT SELECT ON public.confirmed_reply_patterns TO nostrmash_runtime;
    END IF;
    IF to_regclass('public.spam_accounts') IS NOT NULL THEN
        REVOKE ALL ON public.spam_accounts FROM nostrmash_runtime;
        GRANT SELECT ON public.spam_accounts TO nostrmash_runtime;
    END IF;
END $$;

ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO nostrmash_runtime;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO nostrmash_runtime;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO nostrmash_runtime;

COMMIT;
