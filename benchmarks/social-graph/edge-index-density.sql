\set ON_ERROR_STOP on

DO $guard$
BEGIN
    IF current_database() <> 'social_graph_density_bench' THEN
        RAISE EXCEPTION 'Use the disposable social_graph_density_bench database';
    END IF;
END
$guard$;

CREATE SCHEMA graph_density;
SET search_path = graph_density, public;

CREATE TABLE fixture AS
SELECT repeat(t.key, 64) AS followed_pubkey,
       encode(sha256(convert_to('from-' || n, 'UTF8')), 'hex') AS follower_pubkey,
       encode(sha256(convert_to('id-' || n, 'UTF8')), 'hex') AS source_event_id,
       CASE WHEN t.key = 'b' AND n <= 30000 THEN 30000 ELSE n END::bigint AS contact_list_created_at,
       1 AS derivation_version, '2026-01-01 00:00:00+00'::timestamptz AS updated_at,
       n AS author_number
FROM (VALUES ('a'), ('b')) t(key) CROSS JOIN generate_series(1, 80000) n;

-- Only the cursor index fillfactor varies. Include the other application
-- indexes so measured write amplification includes the entire edge row.
CREATE PROCEDURE setup_edges(relation_name text, density int)
LANGUAGE plpgsql AS $setup$
BEGIN
    EXECUTE format('CREATE TABLE %I AS SELECT followed_pubkey, follower_pubkey, source_event_id,
        contact_list_created_at, derivation_version, updated_at FROM fixture', relation_name);
    EXECUTE format('ALTER TABLE %I ADD PRIMARY KEY (followed_pubkey, follower_pubkey)', relation_name);
    EXECUTE format('CREATE INDEX ON %I (follower_pubkey)', relation_name);
    EXECUTE format('CREATE INDEX ON %I (follower_pubkey, followed_pubkey)', relation_name);
    EXECUTE format('CREATE INDEX ON %I (source_event_id)', relation_name);
    EXECUTE format('CREATE INDEX %I ON %I
        (followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC)
        WITH (fillfactor = %s)', relation_name || '_lookup', relation_name, density);
END
$setup$;

CALL setup_edges('default_edges', 90);
CALL setup_edges('denser_edges', 100);
CALL setup_edges('reserved_edges', 70);
CALL setup_edges('balanced_edges', 80);

CREATE PROCEDURE replace_lists(relation_name text, cycle int)
LANGUAGE plpgsql AS $replace$
BEGIN
    EXECUTE format('DELETE FROM %I e USING fixture f
        WHERE f.followed_pubkey = e.followed_pubkey AND f.follower_pubkey = e.follower_pubkey
          AND f.author_number %% 8 = $1 %% 8', relation_name) USING cycle;
    EXECUTE format('INSERT INTO %I
        SELECT followed_pubkey, follower_pubkey,
               encode(sha256(convert_to(source_event_id || $1, ''UTF8'')), ''hex''),
               contact_list_created_at + ($1 / 8), derivation_version, updated_at
        FROM fixture WHERE author_number %% 8 = $1 %% 8', relation_name) USING cycle;
END
$replace$;

CREATE TABLE measurements(layout text, cycle int, cursor_index_bytes bigint, durable_bytes bigint);
CREATE TABLE wal_measurements(layout text, cycle int, generated_wal_bytes bigint, elapsed_ms numeric);
CREATE PROCEDURE measure_replacement(relation_name text, cycle int)
LANGUAGE plpgsql AS $measure$
DECLARE
    start_lsn pg_lsn := pg_current_wal_insert_lsn();
    started_at timestamptz := clock_timestamp();
BEGIN
    CALL replace_lists(relation_name, cycle);
    INSERT INTO wal_measurements VALUES (relation_name, cycle,
        pg_wal_lsn_diff(pg_current_wal_insert_lsn(), start_lsn),
        extract(epoch FROM clock_timestamp() - started_at) * 1000);
END
$measure$;

INSERT INTO measurements
SELECT name, 0, pg_relation_size((name || '_lookup')::regclass), pg_total_relation_size(name::regclass)
FROM (VALUES ('default_edges'), ('denser_edges'), ('reserved_edges'), ('balanced_edges')) layouts(name);

-- Replace lists in rotating order. All candidates vacuum on the same cadence.
SELECT command FROM generate_series(1, 12) cycle
CROSS JOIN LATERAL (
    SELECT (layout + cycle) % 4 AS ord, format('CALL measure_replacement(%L, %s)', name, cycle) AS command
    FROM (VALUES (0, 'default_edges'), (1, 'denser_edges'), (2, 'reserved_edges'), (3, 'balanced_edges')) v(layout, name)
    UNION ALL SELECT 4, 'VACUUM (ANALYZE) default_edges, denser_edges, reserved_edges, balanced_edges' WHERE cycle % 2 = 0
    UNION ALL SELECT 5, format('INSERT INTO measurements
        SELECT name, %s, pg_relation_size((name || ''_lookup'')::regclass), pg_total_relation_size(name::regclass)
        FROM (VALUES (''default_edges''), (''denser_edges''), (''reserved_edges''), (''balanced_edges'')) layouts(name)', cycle)
) steps ORDER BY cycle, ord
\gexec

TABLE measurements ORDER BY cycle, layout;
SELECT layout, sum(generated_wal_bytes) AS replacement_wal_bytes,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY elapsed_ms)::numeric, 2) AS median_replacement_ms
FROM wal_measurements GROUP BY layout ORDER BY layout;

CREATE TABLE cursors AS
SELECT 'spread' AS label, spread.* FROM (
    SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at
    FROM default_edges WHERE followed_pubkey = repeat('a', 64)
    ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey OFFSET 60000 LIMIT 1
) spread
UNION ALL
SELECT 'tie', collision.* FROM (
    SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at
    FROM default_edges WHERE followed_pubkey = repeat('b', 64) AND contact_list_created_at = 30001
    ORDER BY source_event_id DESC, follower_pubkey OFFSET 15000 LIMIT 1
) collision;

DO $parity$
DECLARE
    candidate text;
    cursor_row record;
    query text;
    actual text[];
    expected text[];
    plan_line record;
BEGIN
    IF (SELECT count(*) FROM cursors) <> 2 THEN
        RAISE EXCEPTION 'Expected both deep cursors';
    END IF;
    FOR cursor_row IN SELECT * FROM cursors ORDER BY label LOOP
        expected := NULL;
        FOREACH candidate IN ARRAY ARRAY['default_edges', 'denser_edges', 'reserved_edges', 'balanced_edges'] LOOP
            query := format('SELECT follower_pubkey, source_event_id, contact_list_created_at
                FROM %I WHERE followed_pubkey = %L AND (contact_list_created_at, source_event_id) <= (%L, %L)
                AND (contact_list_created_at < %L OR (contact_list_created_at = %L AND source_event_id < %L)
                  OR (contact_list_created_at = %L AND source_event_id = %L AND follower_pubkey > %L))
                ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC LIMIT 51',
                candidate, cursor_row.followed_pubkey, cursor_row.contact_list_created_at, cursor_row.source_event_id,
                cursor_row.contact_list_created_at, cursor_row.contact_list_created_at, cursor_row.source_event_id,
                cursor_row.contact_list_created_at, cursor_row.source_event_id, cursor_row.follower_pubkey);
            EXECUTE 'SELECT array_agg(row(p.*)::text ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey) FROM (' || query || ') p'
                INTO actual;
            IF expected IS NULL THEN
                expected := actual;
            END IF;
            IF cardinality(actual) IS DISTINCT FROM 51 OR actual IS DISTINCT FROM expected THEN
                RAISE EXCEPTION 'Layout % changed cursor %', candidate, cursor_row.label;
            END IF;
            RAISE NOTICE 'layout %, cursor %', candidate, cursor_row.label;
            FOR plan_line IN EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) ' || query LOOP
                RAISE NOTICE '%', plan_line."QUERY PLAN";
            END LOOP;
        END LOOP;
    END LOOP;
END
$parity$;

-- Seed multiple list sizes for individual replacements while preserving both
-- 80,000-edge incoming hubs. Each author's replacement writes one witness ID
-- across its entire outgoing list, including its two hub links.
CREATE TABLE replacement_lists AS
SELECT n AS author, encode(sha256(convert_to('from-' || n, 'UTF8')), 'hex') AS follower_pubkey,
       ARRAY(SELECT encode(sha256(convert_to('other-' || k, 'UTF8')), 'hex')
             FROM generate_series(1, CASE WHEN n % 127 = 0 THEN 500 WHEN n % 11 = 0 THEN 80 ELSE 16 END) k)
       || ARRAY[repeat('a',64),repeat('b',64)] AS followed
FROM generate_series(1,2000) n;
ALTER TABLE replacement_lists ADD PRIMARY KEY(author);

SELECT format('INSERT INTO %I
    SELECT t.followed, r.follower_pubkey, encode(sha256(convert_to(''extra-'' || r.author, ''UTF8'')), ''hex''),
           r.author, 1, now() FROM replacement_lists r CROSS JOIN LATERAL unnest(r.followed) t(followed)
    ON CONFLICT DO NOTHING', name)
FROM (VALUES ('default_edges'), ('balanced_edges'), ('reserved_edges')) layouts(name)
\gexec
VACUUM (ANALYZE) default_edges, balanced_edges, reserved_edges;
