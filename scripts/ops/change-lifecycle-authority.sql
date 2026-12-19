\set ON_ERROR_STOP on
-- Run as the authority owner after quiescing all four serving roles and
-- taking deployment exclusion. Supply activate, generation and digest.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
SELECT set_config('nostrmash.cut.activate', :'activate', true) AS activation,
       set_config('nostrmash.cut.generation', :'generation', true) AS generation,
       set_config('nostrmash.cut.digest', :'digest', true) AS digest
\gset
LOCK TABLE public.lifecycle_policy_state IN ACCESS EXCLUSIVE MODE NOWAIT;
LOCK TABLE public.lifecycle_policy_generations IN SHARE ROW EXCLUSIVE MODE NOWAIT;

DO $$
DECLARE
    activating boolean := current_setting('nostrmash.cut.activate')::boolean;
    expected_generation bigint := current_setting('nostrmash.cut.generation')::bigint;
    expected_digest text := current_setting('nostrmash.cut.digest');
    relation_name text;
    trigger_status "char";
    target_relations constant text[] := ARRAY[
        'events', 'event_relays', 'event_references', 'ingest_checkpoints', 'kind_census_events',
        'replaceable_state', 'contact_lists_latest', 'follower_edges', 'search_documents', 'pending_meilisearch_syncs'
    ];
BEGIN
    IF expected_generation <= 0 OR expected_digest !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'a positive generation and exact policy digest are required';
    END IF;
    IF activating THEN
        IF NOT EXISTS (
            SELECT FROM lifecycle_policy_state s JOIN lifecycle_policy_generations p ON p.generation=s.proposed_generation
            WHERE s.singleton AND s.active_generation=0 AND p.generation=expected_generation
                AND p.digest=expected_digest AND p.effective_policy->>'preset'='balanced'
        ) THEN
            RAISE EXCEPTION 'the exact reviewed Balanced proposal must be staged under Legacy';
        END IF;
        IF (SELECT max(migration_id) FROM schema_migrations_audit) <> 'migrations/000185_lifecycle_canonical_write_authority.sql'
            OR (SELECT count(*) FROM schema_migrations_audit WHERE (migration_id, checksum) IN (
                ('migrations/000183_lifecycle_writer_fence.sql', 'f1da4dcb02f7027eacecd1dca11316d075ca84e1a62af60af8415379a2f17dc2'),
                ('migrations/000185_lifecycle_canonical_write_authority.sql', 'a9c129a4aa27d50bb95ed917eb928860f83dcf690973e6648b0b56b04945bb2e')
            )) <> 2 THEN
            RAISE EXCEPTION 'authority migration receipts do not match the reviewed minimum release';
        END IF;
        IF to_regclass('public.historical_effect_scope') IS NOT NULL OR to_regclass('public.binary_graph_control') IS NOT NULL THEN
            RAISE EXCEPTION 'this activation is scoped to the minimum text-graph release';
        END IF;
        IF has_table_privilege('nostrmash_runtime', 'public.lifecycle_policy_state', 'UPDATE')
            OR NOT has_function_privilege('nostrmash_runtime', 'public.lifecycle_claim_canonical_write()', 'EXECUTE') THEN
            RAISE EXCEPTION 'the runtime ACL does not match the reviewed authority boundary';
        END IF;
    ELSIF NOT EXISTS (
        SELECT FROM lifecycle_policy_state s WHERE s.singleton
            AND s.active_generation=expected_generation AND s.active_digest=expected_digest
    ) THEN
        RAISE EXCEPTION 'rollback requires the exact currently active generation and digest';
    END IF;

    FOREACH relation_name IN ARRAY target_relations LOOP
        EXECUTE format('LOCK TABLE public.%I IN SHARE ROW EXCLUSIVE MODE NOWAIT', relation_name);
        SELECT t.tgenabled INTO STRICT trigger_status FROM pg_trigger t
        WHERE t.tgrelid=to_regclass(format('public.%I', relation_name)) AND t.tgname='lifecycle_write_barrier'
             AND t.tgfoid='public.require_active_lifecycle_writer()'::regprocedure;
        IF trigger_status <> (CASE WHEN activating THEN 'D' ELSE 'O' END)::"char" THEN
            RAISE EXCEPTION 'unexpected lifecycle barrier state for %', relation_name;
        END IF;
    END LOOP;

    IF activating THEN
        ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
        FOREACH relation_name IN ARRAY target_relations LOOP
            EXECUTE format('ALTER TABLE public.%I ENABLE TRIGGER lifecycle_write_barrier', relation_name);
        END LOOP;
        UPDATE lifecycle_policy_state SET active_generation=expected_generation, active_digest=expected_digest WHERE singleton;
    ELSE
        UPDATE lifecycle_policy_state SET active_generation=0, active_digest=NULL WHERE singleton;
        ALTER TABLE lifecycle_policy_state ADD CONSTRAINT lifecycle_active_legacy_only CHECK (active_generation=0);
        FOREACH relation_name IN ARRAY target_relations LOOP
            EXECUTE format('ALTER TABLE public.%I DISABLE TRIGGER lifecycle_write_barrier', relation_name);
        END LOOP;
    END IF;
END $$;

SELECT active_generation, active_digest, canonical_closed_before FROM public.lifecycle_policy_state WHERE singleton;
COMMIT;
