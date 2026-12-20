\set ON_ERROR_STOP on
-- Run only during the approved coordinated cut while serving writers are
-- stopped. Disable sign-in for the old login separately and drain its
-- sessions before this transaction. The new login must already be prepared.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
SELECT set_config('nostrmash.history.cutoff', :'first_day', true) AS cutoff,
       set_config('nostrmash.history.epoch', :'epoch', true) AS epoch,
       set_config('nostrmash.history.filter', :'filter_version', true) AS filter,
       set_config('nostrmash.history.derivation', :'derivation_version', true) AS derivation,
       set_config('nostrmash.history.old_login', :'old_login', true) AS old_login,
       set_config('nostrmash.history.writer_login', :'writer_login', true) AS writer_login,
       set_config('nostrmash.history.generation', :'generation', true) AS generation,
       set_config('nostrmash.history.digest', :'digest', true) AS digest
\gset

LOCK TABLE public.lifecycle_policy_state, public.historical_effect_scope
    IN ACCESS EXCLUSIVE MODE NOWAIT;
LOCK TABLE public.events, public.kind_census_events, public.client_author_daily, public.client_daily, public.content_flags_daily,
           public.kind_activity_daily, public.kind_author_daily
    IN SHARE ROW EXCLUSIVE MODE NOWAIT;

DO $$
DECLARE
    first_day date := current_setting('nostrmash.history.cutoff')::date;
    election_epoch text := current_setting('nostrmash.history.epoch');
    filter_version text := current_setting('nostrmash.history.filter');
    derivation_version integer := current_setting('nostrmash.history.derivation')::integer;
    old_login text := current_setting('nostrmash.history.old_login');
    writer_login text := current_setting('nostrmash.history.writer_login');
    expected_generation bigint := current_setting('nostrmash.history.generation')::bigint;
    expected_digest text := current_setting('nostrmash.history.digest');
    cutoff_seconds bigint := extract(epoch FROM first_day::timestamptz);
    relation_name text;
    privilege_name text;
    occupied boolean;
    relations constant text[] := ARRAY[
        'client_author_daily', 'client_daily', 'content_flags_daily', 'kind_activity_daily', 'kind_author_daily'
    ];
BEGIN
    IF writer_login='nostrmash_history_runtime' OR election_epoch LIKE 'production-%' THEN
        IF (first_day,election_epoch,filter_version,derivation_version,old_login,writer_login,expected_generation,expected_digest)
          IS DISTINCT FROM (DATE '2027-01-16','production-balanced-20270116-utc'::text,'trusted_only'::text,1,
            'nostrmash_runtime'::text,'nostrmash_history_runtime'::text,1::bigint,
            '97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62'::text)
          OR clock_timestamp() < timestamptz '2027-01-15 23:59:00+00'
          OR clock_timestamp() >= timestamptz '2027-01-15 23:59:45+00'
          OR (SELECT encode(sha256(convert_to(string_agg(migration_id||'|'||checksum,E'\n'
              ORDER BY migration_id)||E'\n','UTF8')),'hex') FROM public.schema_migrations_audit)
              IS DISTINCT FROM 'b4d46bd6584aab5d587ec269230fba38e5d91ff2e0db0278c3ed6044f136bd0a'
          OR NOT EXISTS (SELECT FROM public.lifecycle_policy_state WHERE singleton AND canonical_closed_before=0)
          OR NOT has_function_privilege(writer_login,'public.lifecycle_claim_canonical_write()','EXECUTE')
          OR NOT has_function_privilege('nostrmash_history_maintenance',
              'public.historical_maintain_generation(bigint,text,text)','EXECUTE')
          OR has_table_privilege('nostrmash_history_maintenance','public.events','INSERT,UPDATE,DELETE,TRUNCATE')
          OR has_function_privilege('nostrmash_history_maintenance','public.historical_prune_sealed(date,integer)','EXECUTE')
          OR NOT has_schema_privilege(writer_login,'lifecycle_expiry','USAGE')
          OR NOT has_function_privilege(writer_login,'lifecycle_expiry.reserve_report_source(bigint,text,text)','EXECUTE')
          OR has_function_privilege(writer_login,'lifecycle_expiry.apply_kind1_ticket(uuid)','EXECUTE')
          OR EXISTS (SELECT FROM lifecycle_expiry.kind1_tickets)
          OR EXISTS (SELECT FROM pg_stat_activity WHERE usename='nostrmash_history_maintenance')
          OR EXISTS (SELECT FROM public.contact_list_crawl WHERE lease_until>now())
          OR EXISTS (SELECT FROM public.jobs WHERE idempotency_key='contact_crawl_first_import:slot'
              AND status IN ('pending','running')) THEN
            RAISE EXCEPTION 'production historical credential, scope, timing or maintenance check failed';
        END IF;
    END IF;
    IF first_day <> current_date + 1 OR election_epoch !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$'
        OR filter_version !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$' OR derivation_version <= 0
        OR old_login !~ '^[a-z][a-z0-9_]{0,62}$' OR writer_login !~ '^[a-z][a-z0-9_]{0,62}$'
        OR old_login = writer_login OR old_login = session_user OR writer_login = session_user THEN
        RAISE EXCEPTION 'a new UTC cohort and different prepared logins are required';
    END IF;
    IF expected_generation <= 0 OR expected_digest !~ '^[0-9a-f]{64}$' OR NOT EXISTS (
        SELECT FROM public.lifecycle_policy_state s
        JOIN public.lifecycle_policy_generations p ON p.generation=s.active_generation
        WHERE s.singleton AND s.active_generation=expected_generation AND s.active_digest=expected_digest
            AND p.digest=expected_digest AND p.effective_policy->>'preset'='balanced'
    ) THEN
        RAISE EXCEPTION 'the exact reviewed Balanced authority is required';
    END IF;
    IF (SELECT count(*) FROM public.schema_migrations_audit WHERE (migration_id, checksum) IN (
        ('migrations/000176_historical_effects_shadow.sql', '9067ba5209f6b9d1fbf58376856c8310eebdec4e847b63108f22bf5856071512'),
        ('migrations/000183_lifecycle_writer_fence.sql', 'f1da4dcb02f7027eacecd1dca11316d075ca84e1a62af60af8415379a2f17dc2'),
        ('migrations/000185_lifecycle_canonical_write_authority.sql', 'a9c129a4aa27d50bb95ed917eb928860f83dcf690973e6648b0b56b04945bb2e')
    )) <> 3 OR EXISTS (
        SELECT FROM public.schema_migrations_audit WHERE migration_id ~ '^migrations/00017[78]_'
    ) THEN
        RAISE EXCEPTION 'the reviewed historical text-graph migrations are required';
    END IF;
    IF (SELECT count(*) FROM pg_roles WHERE ((rolname=old_login AND NOT rolcanlogin) OR (rolname=writer_login AND rolcanlogin))
        AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)) <> 2
        OR pg_has_role(old_login, writer_login, 'MEMBER') OR pg_has_role(writer_login, old_login, 'MEMBER') THEN
        RAISE EXCEPTION 'serving logins must be separate, restricted principals';
    END IF;
    IF EXISTS (SELECT FROM public.historical_effect_scope)
        OR EXISTS (SELECT FROM public.historical_effect_days)
        OR EXISTS (SELECT FROM public.events WHERE created_at>=cutoff_seconds)
        OR EXISTS (SELECT FROM public.kind_census_events WHERE created_at>=cutoff_seconds) THEN
        RAISE EXCEPTION 'the proposed UTC cohort already contains sources or historical state';
    END IF;

    IF EXISTS (SELECT FROM pg_stat_activity WHERE usename IN (old_login, writer_login))
        OR EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database()) THEN
        RAISE EXCEPTION 'serving writers and prepared transactions must be drained before election';
    END IF;
    FOREACH relation_name IN ARRAY relations LOOP
        EXECUTE format('SELECT EXISTS(SELECT FROM public.%I WHERE day >= $1)', relation_name)
            INTO occupied USING first_day;
        IF occupied THEN
            RAISE EXCEPTION 'the proposed UTC cohort overlaps existing rows in %', relation_name;
        END IF;
        EXECUTE format('REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON public.%I FROM %I', relation_name, old_login);
        IF EXISTS (SELECT FROM pg_roles p WHERE p.rolcanlogin AND NOT p.rolsuper
            AND p.rolname <> writer_login AND p.rolname <> session_user
            AND has_table_privilege(p.oid, 'public.' || relation_name, 'INSERT,UPDATE,DELETE,TRUNCATE')) THEN
            RAISE EXCEPTION 'an additional login can write historical compatibility relation %', relation_name;
        END IF;
        FOREACH privilege_name IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE'] LOOP
            IF has_table_privilege(old_login, 'public.' || relation_name, privilege_name) THEN
                RAISE EXCEPTION 'the old principal retains % on %', privilege_name, relation_name;
            END IF;
            IF privilege_name <> 'TRUNCATE' AND NOT has_table_privilege(writer_login, 'public.' || relation_name, privilege_name) THEN
                RAISE EXCEPTION 'the prepared writer lacks % on %', privilege_name, relation_name;
            END IF;
        END LOOP;
    END LOOP;

    INSERT INTO public.historical_effect_scope (epoch, first_day, filter_version, derivation_version,
                                                authority_from, closed_through)
    VALUES (election_epoch, first_day, filter_version, derivation_version, first_day, first_day - 1);
    INSERT INTO public.historical_effect_days (day, epoch, authoritative)
    VALUES (first_day, election_epoch, true);
END $$;

SELECT epoch, authority_from, closed_through, prune_sealed FROM public.historical_effect_scope WHERE singleton;
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT, INSERT, UPDATE, DELETE ON TABLES FROM :"old_login";
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE USAGE, SELECT ON SEQUENCES FROM :"old_login";
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE EXECUTE ON FUNCTIONS FROM :"old_login";
DO $$
BEGIN
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT FROM pg_stat_activity WHERE usename IN (current_setting('nostrmash.history.old_login'),
        current_setting('nostrmash.history.writer_login')))
        OR EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database())
        OR (current_setting('nostrmash.history.writer_login')='nostrmash_history_runtime'
            AND (clock_timestamp()<timestamptz '2027-01-15 23:59:00+00'
                 OR clock_timestamp()>=timestamptz '2027-01-15 23:59:45+00'))
        OR clock_timestamp()::date + 1 <> current_setting('nostrmash.history.cutoff')::date THEN
        RAISE EXCEPTION 'the live UTC election deadline has passed';
    END IF;
END $$;
COMMIT;
