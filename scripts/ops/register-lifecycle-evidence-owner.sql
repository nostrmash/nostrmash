\set ON_ERROR_STOP on
-- Use the database authority owner and the public key obtained directly from
-- the authenticated evidence owner. Import a separately signed inventory
-- after registration. Registration alone does not attest any coverage.
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '500ms';
SET LOCAL statement_timeout = '2s';
SELECT set_config('nostrmash.custody.owner', :'evidence_owner', true) AS evidence_owner,
       set_config('nostrmash.custody.key', :'public_key_hex', true) AS public_key_hex,
       set_config('nostrmash.custody.limit', :'pin_limit', true) AS pin_limit,
       set_config('nostrmash.custody.generation', :'generation', true) AS generation,
       set_config('nostrmash.custody.digest', :'digest', true) AS digest
\gset

DO $$
DECLARE
    requested_owner text := current_setting('nostrmash.custody.owner');
    key_hex text := current_setting('nostrmash.custody.key');
    requested_limit integer := current_setting('nostrmash.custody.limit')::integer;
    requested_generation bigint := current_setting('nostrmash.custody.generation')::bigint;
    requested_digest text := current_setting('nostrmash.custody.digest');
    requested_key bytea;
    existing public.lifecycle_evidence_owners%ROWTYPE;
BEGIN
    IF requested_owner NOT IN ('creator','enforcement','financial','user_references')
        OR key_hex !~ '^[0-9a-f]{64}$' OR key_hex=repeat('0',64)
        OR requested_limit NOT BETWEEN 0 AND 120000
        OR requested_generation <= 0 OR requested_digest !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'a named producer, public key, reviewed limit and exact policy are required';
    END IF;
    PERFORM s.singleton FROM public.lifecycle_policy_state s
        JOIN public.lifecycle_policy_generations g ON g.generation=s.active_generation
        WHERE s.singleton AND s.active_generation=requested_generation AND s.active_digest=requested_digest
            AND g.digest=requested_digest AND g.effective_policy->>'preset'='balanced'
        FOR UPDATE OF s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'the reviewed Balanced authority is not serving';
    END IF;

    requested_key := decode(key_hex,'hex');
    SELECT * INTO existing FROM public.lifecycle_evidence_owners WHERE owner=requested_owner FOR UPDATE;
    IF FOUND THEN
        IF existing.key_epoch=1 AND existing.public_key=requested_key AND existing.pin_limit=requested_limit THEN
            RETURN;
        END IF;
        RAISE EXCEPTION 'producer binding already exists with different operands';
    END IF;
    IF EXISTS (SELECT FROM public.lifecycle_evidence_owners
            WHERE public_key=requested_key OR previous_public_key=requested_key) THEN
        RAISE EXCEPTION 'the authenticated public key is already associated with another producer';
    END IF;
    IF requested_limit + (SELECT coalesce(sum(pin_limit),0) FROM public.lifecycle_evidence_owners) > 120000 THEN
        RAISE EXCEPTION 'the approved producer allocations exceed the custody pool';
    END IF;
    INSERT INTO public.lifecycle_evidence_owners(owner, public_key, pin_limit)
        VALUES (requested_owner, requested_key, requested_limit);
END $$;

SELECT owner,key_epoch,pin_limit,(current_receipt_id IS NOT NULL) AS has_signed_inventory
FROM public.lifecycle_evidence_owners WHERE owner=:'evidence_owner';
COMMIT;
