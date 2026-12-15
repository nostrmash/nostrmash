\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA relay_key_benchmark;
SET search_path = relay_key_benchmark;
CREATE TABLE urls (relay_id integer PRIMARY KEY, url text NOT NULL UNIQUE);
INSERT INTO urls SELECT n, 'wss://relay-'||lpad(n::text,2,'0')||'.example' FROM generate_series(1,58) n;

CREATE TABLE wide (event_id text NOT NULL, relay_url text NOT NULL, pubkey text NOT NULL,
                   seen_at timestamptz NOT NULL, PRIMARY KEY(event_id,relay_url));
CREATE INDEX wide_relay_window ON wide (relay_url,seen_at) INCLUDE(pubkey);
CREATE INDEX wide_global_window ON wide (seen_at DESC) INCLUDE (pubkey,relay_url);
CREATE INDEX wide_author ON wide (pubkey,relay_url,event_id);
CREATE TABLE compact (event_id text NOT NULL, relay_id integer NOT NULL REFERENCES urls(relay_id),
                      pubkey text NOT NULL, seen_at timestamptz NOT NULL, PRIMARY KEY(event_id,relay_id));
CREATE INDEX compact_relay_window ON compact (relay_id,seen_at) INCLUDE(pubkey);
CREATE INDEX compact_global_window ON compact (seen_at DESC) INCLUDE (pubkey,relay_id);
CREATE INDEX compact_author ON compact (pubkey,relay_id,event_id);

CREATE UNLOGGED TABLE source AS
SELECT n, cohort, encode(sha256(convert_to('event-'||n,'UTF8')),'hex') AS event_id,
       encode(sha256(convert_to('author-'||(n%1000),'UTF8')),'hex') AS pubkey,
       1 + (n+cohort*13) % 58 AS relay_id,
       TIMESTAMPTZ '2026-12-01 00:00Z' + (n%7200+(cohort%2)) * interval '1 second' AS seen_at
FROM generate_series(1,50000) n CROSS JOIN generate_series(0,2) cohort;

\timing on
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO wide SELECT event_id,url,pubkey,seen_at FROM source JOIN urls USING(relay_id) ORDER BY n,cohort;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS wide_wal;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO compact SELECT event_id,relay_id,pubkey,seen_at FROM source ORDER BY n,cohort;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS compact_wal;
\timing off

WITH rels(name) AS (VALUES ('wide'::regclass), ('compact'::regclass), ('urls'::regclass))
SELECT name,pg_relation_size(name) AS heap_bytes,pg_indexes_size(name) AS index_bytes,
       pg_total_relation_size(name) AS total_bytes FROM rels;

DO $parity$
BEGIN
    IF EXISTS (SELECT event_id,relay_url,pubkey,seen_at FROM wide
               EXCEPT SELECT event_id,url,pubkey,seen_at FROM compact JOIN urls USING(relay_id))
       OR (SELECT count(*) FROM wide) <> (SELECT count(*) FROM compact)
       OR EXISTS (
           (SELECT DISTINCT ON (event_id) event_id,relay_url FROM wide ORDER BY event_id,seen_at,relay_url)
           EXCEPT
           (SELECT DISTINCT ON (event_id) event_id,url FROM compact JOIN urls USING(relay_id) ORDER BY event_id,seen_at,url)
       ) THEN
        RAISE EXCEPTION 'relay attribution or first-observation ordering differs';
    END IF;
END
$parity$;

-- Exercise earlier first-observation changes in each key
-- layout. The smaller of the two timestamps wins even under equal timestamps.
CREATE TEMP TABLE earlier AS
SELECT event_id,relay_id,pubkey,seen_at - interval '1 day' AS seen_at
FROM source WHERE n%20=0;
INSERT INTO wide (event_id,relay_url,pubkey,seen_at)
SELECT e.event_id,u.url,e.pubkey,e.seen_at FROM earlier e JOIN urls u USING(relay_id)
ON CONFLICT (event_id,relay_url) DO UPDATE SET seen_at=excluded.seen_at
WHERE excluded.seen_at < wide.seen_at;
INSERT INTO compact (event_id,relay_id,pubkey,seen_at)
SELECT event_id,relay_id,pubkey,seen_at FROM earlier
ON CONFLICT (event_id,relay_id) DO UPDATE SET seen_at=excluded.seen_at
WHERE excluded.seen_at < compact.seen_at;

CREATE TEMP VIEW wide_first AS
SELECT DISTINCT ON (w.event_id) w.event_id,w.relay_url,w.seen_at
FROM wide w JOIN urls u ON u.url=w.relay_url JOIN earlier e ON (w.event_id,u.relay_id)=(e.event_id,e.relay_id)
ORDER BY w.event_id,w.seen_at,w.relay_url;
CREATE TEMP VIEW compact_first AS
SELECT DISTINCT ON (c.event_id) c.event_id,u.url AS relay_url,c.seen_at
FROM compact c JOIN earlier e USING(event_id,relay_id) JOIN urls u USING(relay_id)
ORDER BY c.event_id,c.seen_at,u.url;
DO $parity$
BEGIN
    IF EXISTS (TABLE wide_first EXCEPT TABLE compact_first)
       OR EXISTS (TABLE compact_first EXCEPT TABLE wide_first) THEN
        RAISE EXCEPTION 'earlier observation changed attribution';
    END IF;
END
$parity$;

VACUUM ANALYZE wide, compact;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON)
SELECT count(DISTINCT pubkey) FROM wide
WHERE relay_url='wss://relay-01.example' AND seen_at>=TIMESTAMPTZ '2026-12-01 01:00Z';
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON)
SELECT count(DISTINCT c.pubkey) FROM compact c JOIN urls u USING(relay_id)
WHERE u.url='wss://relay-01.example' AND c.seen_at>=TIMESTAMPTZ '2026-12-01 01:00Z';
