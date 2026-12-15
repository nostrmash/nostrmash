\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA relay_skew;
SET search_path = relay_skew;
CREATE TABLE canonical (event_id text PRIMARY KEY);
CREATE TABLE url_dictionary (
    relay_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    url text NOT NULL UNIQUE
);
CREATE TABLE event_relays (
    event_id text REFERENCES canonical(event_id) ON DELETE CASCADE,
    relay_url text, pubkey text NOT NULL, seen_at timestamptz NOT NULL,
    is_first_seen boolean NOT NULL DEFAULT true, PRIMARY KEY (event_id,relay_url)
);
CREATE TABLE compact (
    event_id text REFERENCES canonical(event_id) ON DELETE CASCADE,
    relay_id integer REFERENCES url_dictionary(relay_id),
    pubkey text NOT NULL, seen_at timestamptz NOT NULL,
    is_first_seen boolean NOT NULL, PRIMARY KEY (event_id,relay_id)
);
CREATE INDEX ON event_relays(relay_url,seen_at) INCLUDE(pubkey);
CREATE INDEX ON compact(relay_id,seen_at) INCLUDE(pubkey);
CREATE INDEX ON event_relays(pubkey,relay_url,event_id);
CREATE INDEX ON compact(pubkey,relay_id,event_id);
CREATE INDEX ON event_relays(seen_at,event_id) WHERE NOT is_first_seen;
CREATE INDEX ON compact(seen_at,event_id) WHERE NOT is_first_seen;
\ir ../../migrations/000072_event_relays_is_first_seen_trigger_fix.sql

-- A prototype that serializes observations of the same event, preserves
-- exact URL aliases and compares the lexical URL rather than dictionary IDs.
CREATE FUNCTION observe(event_key text, relay text, author text, first_at timestamptz)
RETURNS boolean LANGUAGE plpgsql
AS $observe$
DECLARE
    rid integer;
    first_marker boolean;
    changed bigint;
BEGIN
    PERFORM 1 FROM canonical WHERE event_id=event_key FOR NO KEY UPDATE;
    SELECT relay_id INTO rid FROM url_dictionary WHERE url=relay;
    IF NOT FOUND THEN
        INSERT INTO url_dictionary(url) VALUES (relay) ON CONFLICT DO NOTHING
        RETURNING relay_id INTO rid;
        IF NOT FOUND THEN SELECT relay_id INTO STRICT rid FROM url_dictionary WHERE url=relay; END IF;
    END IF;
    SELECT NOT EXISTS (
        SELECT FROM compact c JOIN url_dictionary u USING(relay_id)
        WHERE c.event_id=event_key AND c.relay_id<>rid
          AND (c.seen_at,u.url) < (first_at,relay)
    ) INTO first_marker;

    INSERT INTO compact AS c VALUES (event_key,rid,author,first_at,first_marker)
    ON CONFLICT(event_id,relay_id) DO UPDATE SET seen_at=excluded.seen_at,
        is_first_seen=excluded.is_first_seen
    WHERE excluded.seen_at < c.seen_at;
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed = 0 THEN RETURN false; END IF;
    IF first_marker THEN
        UPDATE compact c SET is_first_seen=false
        WHERE c.event_id=event_key AND c.relay_id<>rid AND c.is_first_seen;
    END IF;
    RETURN true;
END
$observe$;

CREATE UNLOGGED TABLE source AS
SELECT n,i,encode(sha256(convert_to('event-'||n,'UTF8')),'hex') AS event_id,
       encode(sha256(convert_to('author-'||(n%2400),'UTF8')),'hex') AS pubkey,
       'wss://relay-'||lpad(k::text,2,'0')||'.example'||CASE WHEN k%4=0 THEN '/long/path/to/relay' ELSE '' END AS url,
       TIMESTAMPTZ '2026-12-01 00:00Z' + (n%7200+(i%2))*interval '1 second' AS seen_at
FROM generate_series(1,18000) n
CROSS JOIN LATERAL generate_series(1,CASE WHEN n%100<67 THEN 1 WHEN n%100<96 THEN 2 ELSE 8 END) i
CROSS JOIN LATERAL (VALUES (CASE WHEN n%100<38 AND i=1 THEN 1 ELSE 2+((n+i*13)%57) END)) r(k);
INSERT INTO canonical SELECT event_id FROM source WHERE i=1;
-- Seed aliases in opposite order to verify that lexical ties do not use ID.
INSERT INTO url_dictionary(url) VALUES ('wss://relay-01.example/'),('wss://relay-01.example');

\timing on
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO event_relays(event_id,relay_url,pubkey,seen_at)
SELECT event_id,url,pubkey,seen_at FROM source ORDER BY n,i;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS wide_fresh_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
SELECT count(*) FROM (SELECT * FROM source ORDER BY n,i) s WHERE observe(event_id,url,pubkey,seen_at);
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS compact_fresh_wal_bytes;
\timing off

CREATE TEMP VIEW compact_text AS
SELECT c.event_id,u.url,c.pubkey,c.seen_at,c.is_first_seen FROM compact c JOIN url_dictionary u USING(relay_id);
CREATE TEMP TABLE revisit AS
SELECT event_id,url,pubkey,seen_at - CASE WHEN n%7=0 THEN interval '1 day' ELSE interval '0' END AS seen_at
FROM source WHERE i=1 AND n%4=0;
-- An alias at precisely the same time is a distinct sighting.
INSERT INTO revisit SELECT event_id,url||'/',pubkey,seen_at FROM source
WHERE i=1 AND url='wss://relay-01.example' AND n%1000=0;

CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO event_relays AS w(event_id,relay_url,pubkey,seen_at) TABLE revisit
ON CONFLICT(event_id,relay_url) DO UPDATE SET seen_at=least(w.seen_at,excluded.seen_at);
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS wide_revisit_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
SELECT count(*) FROM revisit WHERE observe(event_id,url,pubkey,seen_at);
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS compact_revisit_wal_bytes;

DO $parity$
BEGIN
    IF EXISTS (TABLE event_relays EXCEPT TABLE compact_text)
       OR EXISTS (TABLE compact_text EXCEPT TABLE event_relays) THEN
        RAISE EXCEPTION 'attribution or first markers differ';
    END IF;
END
$parity$;

-- Repeated expiry and parent deletion also exercise the partial and cascading indexes.
DELETE FROM event_relays WHERE NOT is_first_seen AND seen_at < '2026-12-01 00:40Z';
DELETE FROM compact WHERE NOT is_first_seen AND seen_at < '2026-12-01 00:40Z';
DELETE FROM canonical p USING source s WHERE s.n%100=0 AND s.i=1 AND p.event_id=s.event_id;
VACUUM ANALYZE event_relays, compact;
DO $parity$
BEGIN
    IF EXISTS (TABLE event_relays EXCEPT TABLE compact_text)
       OR EXISTS (TABLE compact_text EXCEPT TABLE event_relays) THEN
        RAISE EXCEPTION 'expiry or cascading deletion differs';
    END IF;
END
$parity$;
SELECT pg_total_relation_size('event_relays') AS wide_bytes,
       pg_total_relation_size('compact')+pg_total_relation_size('url_dictionary') AS compact_bytes;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) SELECT count(DISTINCT pubkey)
FROM event_relays WHERE relay_url='wss://relay-01.example' AND seen_at>='2026-12-01 01:00Z';
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) SELECT count(DISTINCT c.pubkey)
FROM compact c JOIN url_dictionary u USING(relay_id)
WHERE u.url='wss://relay-01.example' AND c.seen_at>='2026-12-01 01:00Z';
