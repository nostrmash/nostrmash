\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'social_graph_bench' THEN
        RAISE EXCEPTION 'Use the disposable social_graph_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA graph_benchmark;
SET search_path = graph_benchmark, public;
CREATE TABLE events (id text PRIMARY KEY);
CREATE TABLE edge_baseline (
    followed_pubkey text NOT NULL,
    follower_pubkey text NOT NULL,
    source_event_id text NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    contact_list_created_at bigint NOT NULL,
    derivation_version integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (followed_pubkey, follower_pubkey)
);
CREATE INDEX ON edge_baseline (follower_pubkey);
CREATE INDEX ON edge_baseline (follower_pubkey, followed_pubkey);
CREATE INDEX ON edge_baseline (source_event_id);
CREATE INDEX edge_baseline_ordered ON edge_baseline (
    followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey
);
CREATE FUNCTION bench_key(value text) RETURNS text LANGUAGE sql IMMUTABLE STRICT
AS $$ SELECT encode(sha256(convert_to(value, 'UTF8')), 'hex') $$;
CREATE UNLOGGED TABLE authors AS
SELECT n, bench_key('author-' || n) AS pubkey,
       bench_key('event-' || n) AS event_id, bench_key('updated-' || n) AS updated_id,
       CASE WHEN n % 32 = 0 THEN 4096 WHEN n % 8 = 0 THEN 384
            WHEN n % 2 = 0 THEN 192 ELSE 32 END AS degree
FROM generate_series(1, 1500) n;
CREATE UNLOGGED TABLE targets AS
SELECT n, bench_key('target-' || n) AS pubkey FROM generate_series(1, 32768) n;
CREATE UNIQUE INDEX ON targets(n);
INSERT INTO events SELECT event_id FROM authors UNION ALL SELECT updated_id FROM authors;
INSERT INTO edge_baseline
SELECT t.pubkey, a.pubkey, a.event_id, a.n, 1
FROM authors a
CROSS JOIN LATERAL generate_series(1, a.degree) pos(n)
JOIN targets t ON t.n = CASE WHEN pos.n <= 16 THEN pos.n
    ELSE 17 + ((a.n * 1693 + pos.n * 257) % 32752) END;

CREATE TABLE edge_bulk (LIKE edge_baseline INCLUDING ALL);
CREATE TABLE edge_delta (LIKE edge_baseline INCLUDING ALL);
ALTER TABLE edge_bulk ADD FOREIGN KEY (source_event_id) REFERENCES events(id) ON DELETE CASCADE;
ALTER TABLE edge_delta ADD FOREIGN KEY (source_event_id) REFERENCES events(id) ON DELETE CASCADE;
INSERT INTO edge_bulk SELECT * FROM edge_baseline;
INSERT INTO edge_delta SELECT * FROM edge_baseline;
VACUUM (ANALYZE) edge_baseline;
VACUUM (ANALYZE) edge_bulk;
VACUUM (ANALYZE) edge_delta;

CREATE UNLOGGED TABLE changes AS
SELECT a.pubkey, a.updated_id, a.n + 1500 AS created_at, a.degree,
       a.n % 11 = 0 AS replace_all, a.n % 7 = 0 AS empty,
       CASE WHEN a.n % 7 = 0 THEN 0
            WHEN a.n % 11 = 0 THEN a.degree
            ELSE GREATEST(a.degree / 100, 1) END AS additions
FROM authors a
WHERE a.n % 9 = 0 OR a.n % 32 = 0;
CREATE UNLOGGED TABLE next_edges AS
SELECT c.pubkey, c.updated_id, c.created_at, old.followed_pubkey
FROM changes c
CROSS JOIN LATERAL (
    SELECT followed_pubkey
    FROM edge_baseline e
    WHERE e.follower_pubkey = c.pubkey
    ORDER BY followed_pubkey OFFSET GREATEST(c.degree / 100, 1)
) old
WHERE NOT c.replace_all AND NOT c.empty
UNION ALL
SELECT c.pubkey, c.updated_id, c.created_at,
       bench_key('added-' || c.pubkey || '-' || n)
FROM changes c CROSS JOIN LATERAL generate_series(1, c.additions) n;
CREATE INDEX ON next_edges (pubkey, followed_pubkey);
SELECT count(*) AS edges, round(avg(pg_column_size(e)), 0) AS mean_row_bytes
FROM edge_baseline e;
SELECT indexrelname, pg_relation_size(indexrelid) AS bytes
FROM pg_stat_user_indexes WHERE relname = 'edge_baseline' ORDER BY indexrelname;
SELECT count(*) AS authors, sum(degree) AS prior_edges, count(*) FILTER (WHERE empty) AS empty_lists,
       sum(additions) AS added_edges, (SELECT count(*) FROM next_edges) AS next_edges
FROM changes;
SELECT pg_relation_size('edge_baseline') AS heap_bytes,
       pg_indexes_size('edge_baseline') AS index_bytes,
       pg_total_relation_size('edge_baseline') AS total_bytes;
CHECKPOINT;

-- Compare mutations against independent copies starting with identical data.
-- The old row loop here executes inside PostgreSQL, avoiding network
-- round-trip cost. Writers all use the same foreign-key/index obligations.
CREATE PROCEDURE apply_changes(variant text)
LANGUAGE plpgsql AS $$
DECLARE
    author record;
    target record;
    edges regclass;
BEGIN
    edges := CASE variant WHEN 'row_loop' THEN 'edge_baseline'::regclass
                         WHEN 'bulk' THEN 'edge_bulk'::regclass
                         WHEN 'delta' THEN 'edge_delta'::regclass END;
    FOR author IN SELECT * FROM changes ORDER BY pubkey LOOP
        IF variant = 'delta' THEN
            DELETE FROM edge_delta e WHERE e.follower_pubkey = author.pubkey
                AND NOT EXISTS (SELECT FROM next_edges n WHERE n.pubkey = author.pubkey
                                AND n.followed_pubkey = e.followed_pubkey);
            UPDATE edge_delta e
            SET source_event_id = author.updated_id, contact_list_created_at = author.created_at,
                updated_at = now()
            WHERE e.follower_pubkey = author.pubkey;
            INSERT INTO edge_delta SELECT followed_pubkey, pubkey, updated_id, created_at, 1
                FROM next_edges WHERE pubkey = author.pubkey
                ON CONFLICT (followed_pubkey, follower_pubkey) DO NOTHING;
        ELSE
            EXECUTE format('DELETE FROM %s WHERE follower_pubkey = $1', edges) USING author.pubkey;
            IF variant = 'row_loop' THEN
                FOR target IN SELECT * FROM next_edges WHERE pubkey = author.pubkey LOOP
                    INSERT INTO edge_baseline VALUES (target.followed_pubkey, target.pubkey,
                        target.updated_id, target.created_at, 1);
                END LOOP;
            ELSE
                INSERT INTO edge_bulk SELECT followed_pubkey, pubkey, updated_id, created_at, 1
                    FROM next_edges WHERE pubkey = author.pubkey;
            END IF;
        END IF;
    END LOOP;
END $$;
\timing on
SELECT pg_current_wal_insert_lsn() AS start_row_loop \gset
CALL apply_changes('row_loop');
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start_row_loop') AS row_loop_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start_bulk \gset
CALL apply_changes('bulk');
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start_bulk') AS bulk_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start_delta \gset
CALL apply_changes('delta');
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start_delta') AS delta_wal_bytes;
\timing off
DO $parity$
BEGIN
    IF EXISTS (
        (SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                derivation_version FROM edge_baseline
         EXCEPT
         SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                derivation_version FROM edge_bulk)
        UNION ALL
        (SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                derivation_version FROM edge_bulk
         EXCEPT
         SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                derivation_version FROM edge_delta)
        UNION ALL
        (SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                derivation_version FROM edge_delta
         EXCEPT
         SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at,
                derivation_version FROM edge_baseline)
    ) THEN
        RAISE EXCEPTION 'Edge provenance differs between mutation strategies';
    END IF;
END
$parity$;
SELECT relname, pg_relation_size(relid) AS heap_bytes, pg_indexes_size(relid) AS index_bytes,
       n_live_tup, n_dead_tup
FROM pg_stat_user_tables WHERE relname IN ('edge_baseline', 'edge_bulk', 'edge_delta')
ORDER BY relname;

SELECT bench_key('target-1') AS hub \gset
EXPLAIN (ANALYZE, BUFFERS)
SELECT follower_pubkey, source_event_id FROM edge_baseline WHERE followed_pubkey = :'hub'
ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey LIMIT 50;
BEGIN;
DROP INDEX edge_baseline_ordered;
EXPLAIN (ANALYZE, BUFFERS)
SELECT follower_pubkey, source_event_id FROM edge_baseline WHERE followed_pubkey = :'hub'
ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey LIMIT 50;
ROLLBACK;
BEGIN;
DROP INDEX edge_baseline_ordered;
CREATE INDEX edge_baseline_time_prefix ON edge_baseline (followed_pubkey, contact_list_created_at DESC);
SELECT pg_relation_size('edge_baseline_time_prefix') AS narrow_time_prefix_bytes;
EXPLAIN (ANALYZE, BUFFERS)
SELECT follower_pubkey, source_event_id FROM edge_baseline WHERE followed_pubkey = :'hub'
ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey LIMIT 50;
ROLLBACK;
