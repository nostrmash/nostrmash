\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'social_graph_pagination_bench' THEN
        RAISE EXCEPTION 'Use the disposable social_graph_pagination_bench database';
    END IF;
END
$guard$;
CREATE EXTENSION IF NOT EXISTS pg_buffercache;
CREATE SCHEMA graph_pagination;
SET search_path = graph_pagination, public;
CREATE TABLE incoming (
    followed_pubkey text NOT NULL,
    follower_pubkey text NOT NULL,
    source_event_id text NOT NULL,
    contact_list_created_at bigint NOT NULL,
    PRIMARY KEY (followed_pubkey, follower_pubkey)
);
INSERT INTO incoming
SELECT repeat(t.key, 64),
       encode(sha256(convert_to('from-' || n, 'UTF8')), 'hex'),
       encode(sha256(convert_to('id-' || n, 'UTF8')), 'hex'),
       CASE WHEN t.key='a' THEN n
            WHEN n <= 30000 THEN 30000
            ELSE n END
FROM (VALUES ('a'),('b')) t(key) CROSS JOIN generate_series(1,80000) n;
VACUUM (ANALYZE) incoming;
CREATE TABLE cursors AS
SELECT 'spread deep' AS label, following.*
FROM (
    SELECT * FROM incoming WHERE followed_pubkey=repeat('a',64)
    ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC OFFSET 60000 LIMIT 1
) following
UNION ALL
SELECT 'collision deep', following.*
FROM (
    SELECT * FROM incoming WHERE followed_pubkey=repeat('b',64) AND contact_list_created_at=30000
    ORDER BY source_event_id DESC, follower_pubkey ASC OFFSET 20000 LIMIT 1
) following;

-- Remove only this disposable cluster's shared buffers. The OS disk cache
-- may remain warm. Measure index and heap reads independently of elapsed time.
CREATE PROCEDURE evaluate(index_definition text)
LANGUAGE plpgsql AS $$
DECLARE
    cursor_row record;
    plan_line record;
    statement text;
    expected text[];
    actual text[];
BEGIN
    EXECUTE 'CREATE INDEX bench_order ON incoming ' || index_definition;
    RAISE NOTICE 'layout %: index bytes %', index_definition, pg_relation_size('bench_order');
    FOR cursor_row IN SELECT * FROM cursors ORDER BY label LOOP
        FOR bound_variant IN 0..2 LOOP
            PERFORM pg_buffercache_evict_relation('incoming'::regclass);
            PERFORM pg_buffercache_evict_relation('bench_order'::regclass);
            statement := format(
                'SELECT follower_pubkey, source_event_id, contact_list_created_at FROM incoming WHERE followed_pubkey=%L %s AND (contact_list_created_at < %L OR (contact_list_created_at=%L AND source_event_id < %L) OR (contact_list_created_at=%L AND source_event_id=%L AND follower_pubkey > %L)) ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC LIMIT 51',
                cursor_row.followed_pubkey,
                CASE bound_variant
                    WHEN 1 THEN format('AND contact_list_created_at <= %L', cursor_row.contact_list_created_at)
                    WHEN 2 THEN format('AND (contact_list_created_at, source_event_id) <= (%L, %L)',
                        cursor_row.contact_list_created_at, cursor_row.source_event_id)
                    ELSE ''
                END,
                cursor_row.contact_list_created_at, cursor_row.contact_list_created_at,
                cursor_row.source_event_id, cursor_row.contact_list_created_at,
                cursor_row.source_event_id, cursor_row.follower_pubkey);
            RAISE NOTICE 'case %, bound variant %', cursor_row.label, bound_variant;
            FOR plan_line IN EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) ' || statement LOOP
                RAISE NOTICE '%', plan_line."QUERY PLAN";
            END LOOP;
            EXECUTE 'SELECT ARRAY(SELECT follower_pubkey FROM (' || statement || ') page
                ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC)'
            INTO actual;
            IF bound_variant = 0 THEN
                expected := actual;
            ELSIF actual IS DISTINCT FROM expected THEN
                RAISE EXCEPTION 'candidate bound changed page order for %', cursor_row.label;
            END IF;
        END LOOP;
    END LOOP;
    DROP INDEX bench_order;
END;
$$;

CALL evaluate('(followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC)');
CALL evaluate('(followed_pubkey, contact_list_created_at DESC, source_event_id DESC)');
CALL evaluate('(followed_pubkey, contact_list_created_at DESC)');
