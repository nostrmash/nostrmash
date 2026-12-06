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
DO $$ BEGIN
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
