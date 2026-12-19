\set ON_ERROR_STOP on
-- The maintenance login and non-login owner are pre-provisioned separately.
-- Run as the DBA with the historical scope empty, before the authority cut.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
SELECT set_config('nostrmash.history.writer_login', :'writer_login', true) AS writer_login
\gset

DO $$
DECLARE
    writer_login text := current_setting('nostrmash.history.writer_login');
BEGIN
    IF EXISTS (SELECT FROM public.historical_effect_scope)
        OR writer_login IN ('nostrmash_history_maintenance', 'nostrmash_history_operations')
        OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname=writer_login AND NOT rolsuper)
        OR (SELECT count(*) FROM pg_roles WHERE rolname IN ('nostrmash_history_maintenance','nostrmash_history_operations')
            AND rolcanlogin=(rolname='nostrmash_history_maintenance')
            AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
            AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member=pg_roles.oid)) <> 2 THEN
        RAISE EXCEPTION 'historical maintenance requires empty scope and separate pre-provisioned principals';
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO nostrmash_history_maintenance, nostrmash_history_operations;
ALTER ROLE nostrmash_history_maintenance SET temp_file_limit = '32MB';

GRANT SELECT ON public.historical_effect_scope, public.historical_effect_days, public.historical_effects,
    public.historical_kind_members, public.historical_kind_totals, public.historical_attribute_totals,
    public.historical_client_members TO nostrmash_history_operations;
GRANT UPDATE (closed_through) ON public.historical_effect_scope TO nostrmash_history_operations;
GRANT INSERT (day, epoch, authoritative, partial_reason),
    UPDATE (revision, partial_reason, sealed_at, stored_count, census_count, observed_count)
    ON public.historical_effect_days TO nostrmash_history_operations;

-- The login may invoke only the generation-pinned calendar operation. The
-- function's owner can change calendar fields and has no delete privileges.
CREATE FUNCTION public.historical_maintain_generation(expected_generation bigint, expected_digest text, operation text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
BEGIN
    IF expected_generation <= 0 OR expected_digest IS NULL OR NOT EXISTS (
        SELECT FROM public.lifecycle_claim_canonical_write() a
        WHERE a.generation=expected_generation AND a.digest=expected_digest AND a.manifest->>'preset'='balanced'
    ) OR NOT EXISTS (SELECT FROM public.historical_effect_scope WHERE authority_from IS NOT NULL AND NOT prune_sealed)
        OR NOT (SELECT setting::bigint BETWEEN 0 AND 32768 FROM pg_settings WHERE name='temp_file_limit') THEN
        RAISE EXCEPTION 'historical maintenance requires the elected policy, live scope and temporary-file limit';
    END IF;
    CASE operation
    WHEN 'open' THEN
        PERFORM public.historical_open_day((now() AT TIME ZONE 'UTC')::date);
        PERFORM public.historical_open_day((now() AT TIME ZONE 'UTC')::date+1);
        RETURN 'opened';
    WHEN 'seal' THEN
        RETURN public.historical_seal_next();
    ELSE
        RAISE EXCEPTION 'unknown historical maintenance operation';
    END CASE;
END $$;

GRANT CREATE ON SCHEMA public TO nostrmash_history_operations;
ALTER FUNCTION public.historical_maintain_generation(bigint,text,text) OWNER TO nostrmash_history_operations;
REVOKE CREATE ON SCHEMA public FROM nostrmash_history_operations;
ALTER FUNCTION public.historical_open_day(date) SET search_path = pg_catalog, public, pg_temp;
ALTER FUNCTION public.historical_seal_next() SET search_path = pg_catalog, public, pg_temp;

REVOKE EXECUTE ON FUNCTION public.historical_open_day(date), public.historical_seal_next(),
    public.historical_prune_sealed(date,integer), public.historical_maintain_generation(bigint,text,text)
    FROM PUBLIC, nostrmash_runtime, :"writer_login";
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON public.historical_effect_scope FROM nostrmash_runtime, :"writer_login";
GRANT EXECUTE ON FUNCTION public.lifecycle_claim_canonical_write(), public.historical_open_day(date), public.historical_seal_next()
    TO nostrmash_history_operations;
GRANT EXECUTE ON FUNCTION public.historical_maintain_generation(bigint,text,text) TO nostrmash_history_maintenance;

DO $$
DECLARE
    writer_login text := current_setting('nostrmash.history.writer_login');
BEGIN
    IF has_table_privilege('nostrmash_history_maintenance','public.events','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege('nostrmash_history_maintenance','public.historical_effect_scope','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_table_privilege(writer_login,'public.historical_effect_scope','INSERT,UPDATE,DELETE,TRUNCATE')
        OR has_function_privilege(writer_login,'public.historical_seal_next()','EXECUTE')
        OR has_function_privilege('nostrmash_history_maintenance','public.historical_prune_sealed(date,integer)','EXECUTE') THEN
        RAISE EXCEPTION 'historical writer or maintenance privileges exceed the approved scope';
    END IF;
END $$;
COMMIT;
