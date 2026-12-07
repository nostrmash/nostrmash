\set ON_ERROR_STOP on
-- Run with psql after upgrading all workers. Every batch commits both the
-- replay receipts and the removal of its old payloads. Safe to interrupt
-- and rerun. Read history comes from follower_gain_events.
SET lock_timeout = '2s';
SET statement_timeout = '0';
CREATE OR REPLACE PROCEDURE pg_temp.compact_follow_notifications(batch_size integer, pause_seconds double precision)
LANGUAGE plpgsql AS $$
DECLARE
    after_key text;
    through_key text;
    moved bigint;
    total_moved bigint := 0;
    batches integer := 0;
BEGIN
    IF batch_size NOT BETWEEN 1 AND 20000 OR pause_seconds < 0 THEN
        RAISE EXCEPTION 'invalid compaction batch or pause';
    END IF;
    LOOP
        -- Keyset pages over the existing primary key, including other types,
        -- bound the work even when all remaining pages contain only mentions.
        SELECT max(dedupe_key) INTO through_key FROM (
            SELECT dedupe_key FROM primal_notifications
            WHERE dedupe_key > COALESCE(after_key, '')
            ORDER BY dedupe_key LIMIT batch_size
        ) page;
        EXIT WHEN through_key IS NULL;
        INSERT INTO follow_notification_receipts (fingerprint)
        SELECT sha256(convert_to(dedupe_key, 'UTF8'))
        FROM primal_notifications
        WHERE type = 1 AND dedupe_key > COALESCE(after_key, '') AND dedupe_key <= through_key
        ORDER BY 1 ON CONFLICT DO NOTHING;
        DELETE FROM primal_notifications
        WHERE type = 1 AND dedupe_key > COALESCE(after_key, '') AND dedupe_key <= through_key;
        GET DIAGNOSTICS moved = ROW_COUNT;
        total_moved := total_moved + moved;
        after_key := through_key;
        batches := batches + 1;
        COMMIT;
        IF batches % 100 = 0 THEN
            RAISE NOTICE 'committed % batches, compacted % follow payloads', batches, total_moved;
        END IF;
        PERFORM pg_sleep(pause_seconds);
    END LOOP;
    RAISE NOTICE 'finished, compacted % follow payloads', total_moved;
END;
$$;
CALL pg_temp.compact_follow_notifications(5000, 0.05);
