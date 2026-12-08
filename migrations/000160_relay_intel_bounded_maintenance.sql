-- Tie repair is a one-time historical pass: the live upsert already keeps
-- the lower event id. Deletion discovery follows a notice written for each
-- inserted deletion instead of joining the whole ledger on every wake.
-- Heads that still need projection reconcile are indexed so the steady
-- state is a probe of that partial index.
--
-- The partial index scans relay_config_heads. The cluster statement_timeout
-- is 15s, and the migrate service may set a short lock_timeout. Disable both
-- for this transaction so the build is not cancelled while it waits for and
-- holds the lock.

SET LOCAL statement_timeout = 0;
SET LOCAL lock_timeout = 0;

CREATE TABLE IF NOT EXISTS relay_intel_deletion_notices (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    target_event_id TEXT NOT NULL DEFAULT '',
    deleter_pubkey TEXT NOT NULL DEFAULT '',
    pubkey TEXT NOT NULL DEFAULT '',
    kind INTEGER NOT NULL DEFAULT 0,
    d_tag TEXT NOT NULL DEFAULT '',
    address_created_at BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT relay_intel_deletion_notices_source_check
        CHECK (source IN ('event', 'address'))
);

CREATE INDEX IF NOT EXISTS idx_relay_config_heads_needs_reconcile
    ON relay_config_heads (updated_at)
    WHERE needs_replay OR membership_count = -1;

CREATE OR REPLACE FUNCTION relay_intel_enqueue_deleted_repair(
    p_pubkey TEXT,
    p_kind INTEGER,
    p_d_tag TEXT,
    p_event_id TEXT
) RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO relay_intel_repairs (
        winner_event_id, loser_event_id, pubkey, kind, d_tag, status, attempts
    ) VALUES (
        p_event_id, p_event_id, p_pubkey, p_kind, p_d_tag, 'queued', 0
    )
    ON CONFLICT (winner_event_id) DO UPDATE
        SET status = 'queued',
            finished_at = NULL,
            last_error = 'winner deleted or missing',
            updated_at = now()
      WHERE relay_intel_repairs.status IN ('completed', 'superseded')
         OR (
             relay_intel_repairs.status = 'deleted'
             AND EXISTS (
                 SELECT 1 FROM replaceable_state rs
                 WHERE rs.event_id = relay_intel_repairs.winner_event_id
                   AND rs.pubkey = relay_intel_repairs.pubkey
                   AND rs.kind = relay_intel_repairs.kind
                   AND rs.d_tag = relay_intel_repairs.d_tag
             )
         );
END;
$$;

CREATE OR REPLACE FUNCTION relay_intel_notice_deletion_events()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO relay_intel_deletion_notices (source, target_event_id, deleter_pubkey)
    SELECT 'event', n.target_event_id, n.deleter_pubkey
    FROM new_rows n;
    INSERT INTO relay_intel_work_cursor (work_name, idle, next_run_at)
    VALUES ('deletion_discovery', false, clock_timestamp())
    ON CONFLICT (work_name) DO UPDATE
        SET idle = false,
            next_run_at = clock_timestamp(),
            updated_at = now();
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION relay_intel_notice_deletion_addresses()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO relay_intel_deletion_notices (
        source, pubkey, kind, d_tag, address_created_at
    )
    SELECT 'address', n.pubkey, n.kind, n.d_tag, n.created_at
    FROM new_rows n;
    INSERT INTO relay_intel_work_cursor (work_name, idle, next_run_at)
    VALUES ('deletion_discovery', false, clock_timestamp())
    ON CONFLICT (work_name) DO UPDATE
        SET idle = false,
            next_run_at = clock_timestamp(),
            updated_at = now();
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS relay_intel_wake_deletion_events ON deletion_events;
DROP TRIGGER IF EXISTS relay_intel_wake_deletion_addresses ON deletion_addresses;

CREATE TRIGGER relay_intel_notice_deletion_events
    AFTER INSERT ON deletion_events
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION relay_intel_notice_deletion_events();

CREATE TRIGGER relay_intel_notice_deletion_addresses
    AFTER INSERT ON deletion_addresses
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION relay_intel_notice_deletion_addresses();

DROP FUNCTION IF EXISTS relay_intel_wake_deletion_discovery();

CREATE OR REPLACE FUNCTION repair_replaceable_tie(p_limit INTEGER, p_require_roles BOOLEAN DEFAULT true)
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    rec RECORD;
    hit RECORD;
    repaired INTEGER := 0;
    v_idle BOOLEAN;
    v_next TIMESTAMPTZ;
    v_pubkey TEXT;
    v_kind INTEGER;
    v_d_tag TEXT;
    v_better TEXT;
    v_job BIGINT;
    v_updated INTEGER;
    v_rows INTEGER := 0;
    v_started TIMESTAMPTZ := clock_timestamp();
    v_state TEXT;
    v_job_status TEXT;
    v_job_attempts INTEGER;
    v_job_max INTEGER;
    v_job_error TEXT;
    v_replacement TEXT;
    v_replacement_created BIGINT;
    v_ready BOOLEAN;
    v_del_idle BOOLEAN;
    v_del_next TIMESTAMPTZ;
    v_del_pubkey TEXT;
    v_del_kind INTEGER;
    v_del_d_tag TEXT;
    v_del_rows INTEGER := 0;
BEGIN
    IF p_limit IS NULL OR p_limit < 1 THEN
        p_limit := 100;
    END IF;
    IF p_limit > 200 THEN
        p_limit := 200;
    END IF;
    IF p_require_roles IS NULL THEN
        p_require_roles := true;
    END IF;

    INSERT INTO relay_intel_work_cursor (work_name)
    VALUES ('tie_repair')
    ON CONFLICT (work_name) DO NOTHING;

    SELECT idle, next_run_at, cursor_pubkey, cursor_kind, cursor_d_tag
      INTO v_idle, v_next, v_pubkey, v_kind, v_d_tag
      FROM relay_intel_work_cursor
     WHERE work_name = 'tie_repair'
     FOR UPDATE;

    IF NOT v_idle OR v_next <= clock_timestamp() THEN
        FOR rec IN
            SELECT pubkey, kind, d_tag, event_id, created_at
            FROM replaceable_state
            WHERE (pubkey, kind, d_tag) > (v_pubkey, v_kind, v_d_tag)
            ORDER BY pubkey, kind, d_tag
            LIMIT p_limit
        LOOP
            v_rows := v_rows + 1;
            v_pubkey := rec.pubkey;
            v_kind := rec.kind;
            v_d_tag := rec.d_tag;

            SELECT e.id
              INTO v_better
              FROM events e
             WHERE e.pubkey = rec.pubkey
               AND e.kind = rec.kind
               AND e.created_at = rec.created_at
               AND e.id < rec.event_id
               AND (
                    NOT relay_intel_addressable(rec.kind)
                    OR relay_intel_event_d_tag(e.id) = rec.d_tag
               )
               AND NOT relay_intel_deleted(rec.pubkey, rec.kind, rec.d_tag, e.id, e.created_at)
             ORDER BY e.id ASC
             LIMIT 1;
            IF v_better IS NULL THEN
                CONTINUE;
            END IF;

            v_job := NULL;
            v_job_status := NULL;
            v_job_attempts := NULL;
            v_job_max := NULL;
            SELECT id, status, attempts, max_attempts
              INTO v_job, v_job_status, v_job_attempts, v_job_max
              FROM jobs
             WHERE idempotency_key = 'derive_event_bundle:' || v_better
             FOR UPDATE;
            IF v_job IS NULL THEN
                INSERT INTO jobs (job_type, worker_pool, payload, idempotency_key, max_attempts, run_after)
                VALUES (
                    'derive_event_bundle',
                    'default',
                    jsonb_build_object('event_id', v_better),
                    'derive_event_bundle:' || v_better,
                    5,
                    now()
                )
                ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                RETURNING id, status, attempts, max_attempts
                INTO v_job, v_job_status, v_job_attempts, v_job_max;
            END IF;
            IF v_job IS NULL THEN
                SELECT id, status, attempts, max_attempts
                  INTO v_job, v_job_status, v_job_attempts, v_job_max
                  FROM jobs
                 WHERE idempotency_key = 'derive_event_bundle:' || v_better
                 FOR UPDATE;
            END IF;

            v_updated := 0;
            BEGIN
                PERFORM relay_intel_lock_coordinate(rec.pubkey, rec.kind, rec.d_tag);
                UPDATE replaceable_state
                   SET event_id = v_better,
                       updated_at = now()
                 WHERE pubkey = rec.pubkey
                   AND kind = rec.kind
                   AND d_tag = rec.d_tag
                   AND event_id = rec.event_id
                   AND created_at = rec.created_at;
                GET DIAGNOSTICS v_updated = ROW_COUNT;
            EXCEPTION
                WHEN unique_violation THEN
                    v_updated := 0;
            END;
            IF v_updated = 0 THEN
                CONTINUE;
            END IF;

            DELETE FROM replaceable_event_purge WHERE event_id = v_better;
            INSERT INTO replaceable_event_purge (event_id, created_at)
            VALUES (rec.event_id, rec.created_at)
            ON CONFLICT (event_id) DO NOTHING;

            IF rec.kind IN (3, 10002, 10006, 10007, 10012, 10013, 10050, 10051, 10063, 10102, 30002) THEN
                DELETE FROM relay_role_memberships
                 WHERE pubkey = rec.pubkey
                   AND source_kind = rec.kind
                   AND d_tag = rec.d_tag
                   AND source_event_id = rec.event_id;
                UPDATE relay_config_heads
                   SET event_id = v_better,
                       needs_replay = true,
                       updated_at = now()
                 WHERE pubkey = rec.pubkey
                   AND source_kind = rec.kind
                   AND d_tag = rec.d_tag
                   AND event_id IN (rec.event_id, v_better);
            END IF;

            IF v_job_status = 'running' THEN
                INSERT INTO relay_intel_repairs (
                    winner_event_id, loser_event_id, pubkey, kind, d_tag, status, job_id, attempts, last_error, finished_at
                ) VALUES (
                    v_better, rec.event_id, rec.pubkey, rec.kind, rec.d_tag,
                    'running', v_job, 0, 'derivation already running', NULL
                )
                ON CONFLICT (winner_event_id) DO UPDATE
                    SET loser_event_id = EXCLUDED.loser_event_id,
                        status = 'running',
                        job_id = EXCLUDED.job_id,
                        last_error = EXCLUDED.last_error,
                        finished_at = NULL,
                        updated_at = now();
            ELSIF v_job_status = 'dead' OR COALESCE(v_job_attempts, 0) >= COALESCE(v_job_max, 5) THEN
                INSERT INTO relay_intel_repairs (
                    winner_event_id, loser_event_id, pubkey, kind, d_tag, status, job_id, attempts, last_error
                ) VALUES (
                    v_better, rec.event_id, rec.pubkey, rec.kind, rec.d_tag,
                    'failed', v_job, 5, 'derivation retries exhausted'
                )
                ON CONFLICT (winner_event_id) DO UPDATE
                    SET loser_event_id = EXCLUDED.loser_event_id,
                        status = 'failed',
                        job_id = EXCLUDED.job_id,
                        last_error = EXCLUDED.last_error,
                        updated_at = now();
            ELSIF v_job_status = 'succeeded' THEN
                UPDATE jobs
                   SET status = 'pending',
                       locked_at = NULL,
                       locked_by = NULL,
                       finished_at = NULL,
                       run_after = now(),
                       updated_at = now()
                 WHERE id = v_job
                   AND status = 'succeeded'
                   AND attempts < max_attempts;
                INSERT INTO relay_intel_repairs (
                    winner_event_id, loser_event_id, pubkey, kind, d_tag, status, job_id, attempts, last_error, finished_at
                ) VALUES (
                    v_better, rec.event_id, rec.pubkey, rec.kind, rec.d_tag, 'queued', v_job, 0, NULL, NULL
                )
                ON CONFLICT (winner_event_id) DO UPDATE
                    SET loser_event_id = EXCLUDED.loser_event_id,
                        pubkey = EXCLUDED.pubkey,
                        kind = EXCLUDED.kind,
                        d_tag = EXCLUDED.d_tag,
                        status = 'queued',
                        job_id = EXCLUDED.job_id,
                        last_error = NULL,
                        finished_at = NULL,
                        updated_at = now();
            ELSE
                INSERT INTO relay_intel_repairs (
                    winner_event_id, loser_event_id, pubkey, kind, d_tag, status, job_id, attempts, last_error, finished_at
                ) VALUES (
                    v_better, rec.event_id, rec.pubkey, rec.kind, rec.d_tag, 'queued', v_job, 0, NULL, NULL
                )
                ON CONFLICT (winner_event_id) DO UPDATE
                    SET loser_event_id = EXCLUDED.loser_event_id,
                        pubkey = EXCLUDED.pubkey,
                        kind = EXCLUDED.kind,
                        d_tag = EXCLUDED.d_tag,
                        status = 'queued',
                        job_id = EXCLUDED.job_id,
                        last_error = NULL,
                        finished_at = NULL,
                        updated_at = now();
            END IF;
            repaired := repaired + 1;
        END LOOP;

        IF v_rows < p_limit THEN
            UPDATE relay_intel_work_cursor
               SET cursor_pubkey = '',
                   cursor_kind = 0,
                   cursor_d_tag = '',
                   idle = true,
                   next_run_at = 'infinity',
                   last_completed_at = clock_timestamp(),
                   last_duration_ms = (extract(epoch FROM clock_timestamp() - v_started) * 1000)::bigint,
                   last_rows = v_rows,
                   last_error = NULL,
                   updated_at = now()
             WHERE work_name = 'tie_repair';
        ELSE
            UPDATE relay_intel_work_cursor
               SET cursor_pubkey = v_pubkey,
                   cursor_kind = v_kind,
                   cursor_d_tag = v_d_tag,
                   idle = false,
                   last_rows = v_rows,
                   last_error = NULL,
                   updated_at = now()
             WHERE work_name = 'tie_repair';
        END IF;
    END IF;

    INSERT INTO relay_intel_work_cursor (work_name)
    VALUES ('deletion_discovery')
    ON CONFLICT (work_name) DO NOTHING;

    SELECT idle, next_run_at
      INTO v_del_idle, v_del_next
      FROM relay_intel_work_cursor
     WHERE work_name = 'deletion_discovery'
     FOR UPDATE;

    -- One notice per inserted deletion. Do not join the whole ledger.
    IF NOT v_del_idle OR v_del_next <= clock_timestamp() THEN
        FOR rec IN
            SELECT id, source, target_event_id, deleter_pubkey, pubkey, kind, d_tag, address_created_at
            FROM relay_intel_deletion_notices
            ORDER BY id
            LIMIT p_limit
        LOOP
            v_del_rows := v_del_rows + 1;
            IF rec.source = 'event' THEN
                FOR hit IN
                    SELECT pubkey, kind, d_tag, event_id
                    FROM replaceable_state
                    WHERE event_id = rec.target_event_id
                      AND pubkey = rec.deleter_pubkey
                LOOP
                    PERFORM relay_intel_enqueue_deleted_repair(hit.pubkey, hit.kind, hit.d_tag, hit.event_id);
                END LOOP;
            ELSE
                FOR hit IN
                    SELECT pubkey, kind, d_tag, event_id
                    FROM replaceable_state rs
                    WHERE rs.pubkey = rec.pubkey
                      AND rs.kind = rec.kind
                      AND rs.created_at <= rec.address_created_at
                      AND (
                          (relay_intel_addressable(rs.kind) AND rs.d_tag = rec.d_tag)
                          OR NOT relay_intel_addressable(rs.kind)
                      )
                LOOP
                    PERFORM relay_intel_enqueue_deleted_repair(hit.pubkey, hit.kind, hit.d_tag, hit.event_id);
                END LOOP;
            END IF;
            DELETE FROM relay_intel_deletion_notices WHERE id = rec.id;
        END LOOP;

        IF EXISTS (SELECT 1 FROM relay_intel_deletion_notices) THEN
            UPDATE relay_intel_work_cursor
               SET idle = false,
                   next_run_at = clock_timestamp(),
                   last_rows = v_del_rows,
                   last_error = NULL,
                   updated_at = now()
             WHERE work_name = 'deletion_discovery';
        ELSE
            UPDATE relay_intel_work_cursor
               SET cursor_pubkey = '',
                   cursor_kind = 0,
                   cursor_d_tag = '',
                   idle = true,
                   next_run_at = clock_timestamp() + interval '1 hour',
                   last_completed_at = clock_timestamp(),
                   last_rows = v_del_rows,
                   last_error = NULL,
                   updated_at = now()
             WHERE work_name = 'deletion_discovery';
        END IF;
    END IF;

    FOR rec IN
        SELECT r.winner_event_id, r.loser_event_id, r.pubkey, r.kind, r.d_tag, r.attempts, r.job_id, r.status
        FROM relay_intel_repairs r
        WHERE r.status IN ('pending', 'queued', 'running')
        ORDER BY r.updated_at
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED
    LOOP
        v_job_status := NULL;
        v_job_attempts := NULL;
        v_job_max := NULL;
        v_job_error := NULL;
        IF rec.job_id IS NOT NULL THEN
            SELECT status, attempts, max_attempts, last_error
              INTO v_job_status, v_job_attempts, v_job_max, v_job_error
              FROM jobs
             WHERE id = rec.job_id;
        END IF;
        IF v_job_status IS NULL THEN
            SELECT id, status, attempts, max_attempts, last_error
              INTO v_job, v_job_status, v_job_attempts, v_job_max, v_job_error
              FROM jobs
             WHERE idempotency_key = 'derive_event_bundle:' || rec.winner_event_id;
            IF v_job IS NOT NULL THEN
                UPDATE relay_intel_repairs SET job_id = v_job WHERE winner_event_id = rec.winner_event_id;
            END IF;
        END IF;

        IF relay_intel_deleted(rec.pubkey, rec.kind, rec.d_tag, rec.winner_event_id, COALESCE((
            SELECT created_at FROM events WHERE id = rec.winner_event_id
        ), 0)) OR NOT EXISTS (SELECT 1 FROM events WHERE id = rec.winner_event_id) THEN
            v_replacement := NULL;
            v_replacement_created := NULL;
            SELECT e.id, e.created_at
              INTO v_replacement, v_replacement_created
              FROM events e
             WHERE e.pubkey = rec.pubkey
               AND e.kind = rec.kind
               AND e.id <> rec.winner_event_id
               AND (
                    NOT relay_intel_addressable(rec.kind)
                    OR relay_intel_event_d_tag(e.id) = rec.d_tag
               )
               AND NOT relay_intel_deleted(rec.pubkey, rec.kind, rec.d_tag, e.id, e.created_at)
             ORDER BY e.created_at DESC, e.id ASC
             LIMIT 1;
            IF v_replacement IS NULL THEN
                PERFORM relay_intel_lock_coordinate(rec.pubkey, rec.kind, rec.d_tag);
                DELETE FROM replaceable_state
                 WHERE pubkey = rec.pubkey
                   AND kind = rec.kind
                   AND d_tag = rec.d_tag
                   AND event_id = rec.winner_event_id;
                DELETE FROM relay_role_memberships
                 WHERE pubkey = rec.pubkey
                   AND source_kind = rec.kind
                   AND d_tag = rec.d_tag
                   AND source_event_id = rec.winner_event_id;
                DELETE FROM relay_config_heads
                 WHERE pubkey = rec.pubkey
                   AND source_kind = rec.kind
                   AND d_tag = rec.d_tag
                   AND event_id = rec.winner_event_id;
                IF rec.kind = 0 THEN
                    DELETE FROM profiles_latest
                     WHERE pubkey = rec.pubkey
                       AND metadata_event_id = rec.winner_event_id;
                ELSIF rec.kind = 3 THEN
                    PERFORM relay_intel_remove_contact_projection(rec.pubkey, rec.winner_event_id);
                ELSIF rec.kind = 10002 THEN
                    DELETE FROM relay_lists_latest
                     WHERE pubkey = rec.pubkey
                       AND event_id = rec.winner_event_id;
                ELSIF rec.kind = 10050 THEN
                    DELETE FROM dm_relay_lists_latest
                     WHERE pubkey = rec.pubkey
                       AND event_id = rec.winner_event_id;
                ELSIF rec.kind = 10019 THEN
                    DELETE FROM nutzap_info_latest
                     WHERE pubkey = rec.pubkey
                       AND event_id = rec.winner_event_id;
                END IF;
                INSERT INTO replaceable_event_purge (event_id, created_at)
                SELECT rec.winner_event_id, COALESCE(created_at, 0)
                  FROM events
                 WHERE id = rec.winner_event_id
                ON CONFLICT (event_id) DO NOTHING;
                UPDATE relay_intel_repairs
                   SET status = 'deleted',
                       finished_at = now(),
                       last_error = 'winner deleted or missing',
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
                CONTINUE;
            END IF;

            INSERT INTO jobs (job_type, worker_pool, payload, idempotency_key, max_attempts, run_after)
            VALUES (
                'derive_event_bundle', 'default',
                jsonb_build_object('event_id', v_replacement),
                'derive_event_bundle:' || v_replacement,
                5, now()
            )
            ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL
            DO NOTHING;
            SELECT id, status, attempts, max_attempts, last_error
              INTO v_job, v_job_status, v_job_attempts, v_job_max, v_job_error
              FROM jobs
             WHERE idempotency_key = 'derive_event_bundle:' || v_replacement
             FOR UPDATE;
            PERFORM relay_intel_lock_coordinate(rec.pubkey, rec.kind, rec.d_tag);
            UPDATE replaceable_state
               SET event_id = v_replacement,
                   created_at = v_replacement_created,
                   updated_at = now()
             WHERE pubkey = rec.pubkey
               AND kind = rec.kind
               AND d_tag = rec.d_tag
               AND event_id = rec.winner_event_id;
            SELECT event_id INTO v_state
              FROM replaceable_state
             WHERE pubkey = rec.pubkey
               AND kind = rec.kind
               AND d_tag = rec.d_tag;
            IF v_state IS NULL THEN
                UPDATE relay_intel_repairs
                   SET status = 'deleted',
                       finished_at = now(),
                       last_error = 'winner deleted or missing',
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
                CONTINUE;
            END IF;
            IF v_state <> v_replacement THEN
                UPDATE relay_intel_repairs
                   SET status = 'superseded',
                       finished_at = now(),
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
                CONTINUE;
            END IF;
            DELETE FROM replaceable_event_purge WHERE event_id = v_replacement;
            INSERT INTO replaceable_event_purge (event_id, created_at)
            SELECT rec.winner_event_id, COALESCE(created_at, 0)
              FROM events
             WHERE id = rec.winner_event_id
            ON CONFLICT (event_id) DO NOTHING;
            UPDATE relay_config_heads
               SET event_id = v_replacement,
                   created_at = v_replacement_created,
                   needs_replay = true,
                   updated_at = now()
             WHERE pubkey = rec.pubkey
               AND source_kind = rec.kind
               AND d_tag = rec.d_tag
               AND event_id = rec.winner_event_id;
            DELETE FROM relay_role_memberships
             WHERE pubkey = rec.pubkey
               AND source_kind = rec.kind
               AND d_tag = rec.d_tag
               AND source_event_id = rec.winner_event_id;

            v_ready := false;
            IF v_job_status = 'succeeded' AND v_state = v_replacement THEN
                v_ready := relay_intel_projection_ready(
                    rec.pubkey, rec.kind, rec.d_tag, v_replacement, p_require_roles
                );
            END IF;
            IF v_ready THEN
                UPDATE relay_intel_repairs
                   SET status = 'deleted',
                       finished_at = now(),
                       last_error = 'winner deleted; replacement reconciled',
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            ELSIF v_job_status = 'running' OR v_job_status = 'pending' OR v_job_status IS NULL THEN
                UPDATE relay_intel_repairs
                   SET status = CASE WHEN v_job_status = 'running' THEN 'running' ELSE 'queued' END,
                       last_error = 'replacement pending',
                       finished_at = NULL,
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            ELSIF v_job_status = 'dead' OR (v_job_max IS NOT NULL AND v_job_attempts >= v_job_max) THEN
                UPDATE relay_intel_repairs
                   SET status = 'failed',
                       last_error = 'replacement retries exhausted',
                       finished_at = now(),
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            ELSIF rec.attempts >= 4 THEN
                UPDATE relay_intel_repairs
                   SET status = 'failed',
                       last_error = 'projection inconsistent',
                       finished_at = now(),
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            ELSE
                UPDATE jobs
                   SET status = 'pending',
                       locked_at = NULL,
                       locked_by = NULL,
                       finished_at = NULL,
                       run_after = now(),
                       updated_at = now()
                 WHERE idempotency_key = 'derive_event_bundle:' || v_replacement
                   AND status = 'succeeded';
                UPDATE relay_intel_repairs
                   SET status = 'queued',
                       attempts = attempts + 1,
                       last_error = 'replacement pending',
                       finished_at = NULL,
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            END IF;
            CONTINUE;
        END IF;

        SELECT event_id INTO v_state
          FROM replaceable_state
         WHERE pubkey = rec.pubkey
           AND kind = rec.kind
           AND d_tag = rec.d_tag;
        IF v_state IS NOT NULL AND v_state <> rec.winner_event_id AND v_state <> rec.loser_event_id THEN
            UPDATE relay_intel_repairs
               SET status = 'superseded',
                   finished_at = now(),
                   updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
            CONTINUE;
        END IF;

        IF v_job_status IS NULL THEN
            UPDATE relay_intel_repairs
               SET status = 'failed',
                   last_error = 'derivation job missing',
                   finished_at = now(),
                   updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
        ELSIF v_job_status = 'pending' THEN
            UPDATE relay_intel_repairs
               SET status = 'queued', updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
        ELSIF v_job_status = 'running' THEN
            UPDATE relay_intel_repairs
               SET status = 'running', updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
        ELSIF v_job_status = 'dead' OR v_job_attempts >= v_job_max THEN
            UPDATE relay_intel_repairs
               SET status = 'failed',
                   last_error = COALESCE(v_job_error, 'retries exhausted'),
                   finished_at = now(),
                   updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
        ELSIF v_job_status = 'succeeded' AND v_state = rec.winner_event_id THEN
            v_ready := relay_intel_projection_ready(
                rec.pubkey, rec.kind, rec.d_tag, rec.winner_event_id, p_require_roles
            );
            IF v_ready THEN
                UPDATE relay_intel_repairs
                   SET status = 'completed',
                       finished_at = now(),
                       last_error = NULL,
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            ELSIF rec.attempts >= 4 THEN
                UPDATE relay_intel_repairs
                   SET status = 'failed',
                       last_error = 'projection inconsistent',
                       finished_at = now(),
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            ELSE
                UPDATE jobs
                   SET status = 'pending',
                       locked_at = NULL,
                       locked_by = NULL,
                       finished_at = NULL,
                       run_after = now(),
                       updated_at = now()
                 WHERE id = COALESCE(rec.job_id, v_job)
                   AND status = 'succeeded';
                UPDATE relay_intel_repairs
                   SET status = 'queued',
                       attempts = attempts + 1,
                       last_error = 'projection pending',
                       updated_at = now()
                 WHERE winner_event_id = rec.winner_event_id;
            END IF;
        ELSIF rec.attempts >= 4 THEN
            UPDATE relay_intel_repairs
               SET status = 'failed',
                   last_error = 'derivation finished without the canonical winner',
                   finished_at = now(),
                   updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
        ELSE
            UPDATE jobs
               SET status = 'pending',
                   locked_at = NULL,
                   locked_by = NULL,
                   finished_at = NULL,
                   run_after = now(),
                   updated_at = now()
             WHERE id = rec.job_id
               AND status = 'succeeded';
            UPDATE relay_intel_repairs
               SET status = 'queued',
                   attempts = attempts + 1,
                   updated_at = now()
             WHERE winner_event_id = rec.winner_event_id;
        END IF;
    END LOOP;

    RETURN repaired;
END;
$$;

INSERT INTO relay_intel_deletion_notices (source, target_event_id, deleter_pubkey)
SELECT DISTINCT 'event', de.target_event_id, de.deleter_pubkey
FROM deletion_events de
JOIN replaceable_state rs
  ON rs.event_id = de.target_event_id
 AND rs.pubkey = de.deleter_pubkey
WHERE NOT EXISTS (
    SELECT 1 FROM relay_intel_repairs r
    WHERE r.winner_event_id = rs.event_id
      AND r.status IN ('pending', 'queued', 'running', 'failed')
);

INSERT INTO relay_intel_deletion_notices (source, pubkey, kind, d_tag, address_created_at)
SELECT DISTINCT 'address', da.pubkey, da.kind, da.d_tag, da.created_at
FROM deletion_addresses da
WHERE EXISTS (
    SELECT 1 FROM replaceable_state rs
    WHERE rs.pubkey = da.pubkey
      AND rs.kind = da.kind
      AND rs.created_at <= da.created_at
      AND (
          (relay_intel_addressable(rs.kind) AND rs.d_tag = da.d_tag)
          OR NOT relay_intel_addressable(rs.kind)
      )
      AND NOT EXISTS (
          SELECT 1 FROM relay_intel_repairs r
          WHERE r.winner_event_id = rs.event_id
            AND r.status IN ('pending', 'queued', 'running', 'failed')
      )
);

UPDATE relay_intel_work_cursor
   SET idle = false,
       next_run_at = clock_timestamp(),
       updated_at = now()
 WHERE work_name = 'deletion_discovery'
   AND EXISTS (SELECT 1 FROM relay_intel_deletion_notices);

-- A completed historical pass does not start again. A database that has
-- not finished its first pass keeps the cursor where it is.
UPDATE relay_intel_work_cursor
   SET idle = true,
       next_run_at = 'infinity',
       updated_at = now()
 WHERE work_name = 'tie_repair'
   AND last_completed_at IS NOT NULL;
