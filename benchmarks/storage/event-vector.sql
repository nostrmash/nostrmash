\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA event_vector_benchmark;
SET search_path = event_vector_benchmark;

CREATE TABLE without_vector (
    id text PRIMARY KEY, pubkey text NOT NULL, kind integer NOT NULL,
    created_at bigint NOT NULL, sig text NOT NULL, content text NOT NULL, raw_json jsonb NOT NULL
);
-- Clone before adding the legacy stored column. Leave every other layout and
-- input parameter equal. The current events table has no index on this vector.
CREATE TABLE with_vector (LIKE without_vector INCLUDING ALL);
ALTER TABLE with_vector ADD COLUMN content_tsv tsvector
    GENERATED ALWAYS AS (to_tsvector('simple', coalesce(content, ''))) STORED;

CREATE UNLOGGED TABLE source AS
WITH inputs AS (
    SELECT n, CASE WHEN n%100<53 THEN 1 WHEN n%100<94 THEN 0
                   WHEN n%100<98 THEN 7 ELSE 3 END AS kind,
           encode(sha256(convert_to('event-'||n,'UTF8')),'hex') AS id,
           encode(sha256(convert_to('author-'||(n%3500),'UTF8')),'hex') AS pubkey,
           repeat(encode(sha256(convert_to('sig-'||n,'UTF8')),'hex'),2) AS sig,
           1796083200+n AS created_at
    FROM generate_series(1,30000) n
), words AS (
    SELECT i.*, body.content
    FROM inputs i
    CROSS JOIN LATERAL (
        SELECT string_agg(left(md5(i.n||'-'||w),9),' ' ORDER BY w) AS content
        FROM generate_series(1,CASE WHEN i.kind=7 THEN 1 WHEN i.n%20=0 THEN 85 ELSE 27 END) w
    ) body
)
SELECT id,pubkey,kind,created_at,sig,content,
       jsonb_build_object('id',id,'pubkey',pubkey,'kind',kind,'created_at',created_at,'sig',sig,
                          'content',content,'tags',jsonb_build_array(jsonb_build_array('p',pubkey,''),
                                                                    jsonb_build_array('t','fixture'))) AS raw_json
FROM words;

\timing on
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO with_vector (id,pubkey,kind,created_at,sig,content,raw_json) TABLE source;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS vector_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO without_vector TABLE source;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS no_vector_wal_bytes;
\timing off

DO $parity$
BEGIN
    IF EXISTS (
        SELECT id,pubkey,kind,created_at,sig,content,raw_json FROM with_vector
        EXCEPT TABLE without_vector
    ) OR (SELECT count(*) FROM with_vector) <> (SELECT count(*) FROM without_vector) THEN
        RAISE EXCEPTION 'canonical fields differ';
    END IF;
END
$parity$;
SELECT pg_total_relation_size('with_vector') AS vector_total_bytes,
       pg_total_relation_size('without_vector') AS no_vector_total_bytes;
