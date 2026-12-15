\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA canonical_residual;
SET search_path = canonical_residual, public;

-- Compare equal heap and index definitions before and after removing only the
-- overlapping signed fields. Preserve raw extensions, ordered tags, explicit
-- nulls, and JSONB equality. This is a physical screening fixture whose ids
-- are synthetic. Signature and supported-reader obligations are separate.
CREATE TABLE baseline (
    id text PRIMARY KEY, pubkey text NOT NULL, created_at bigint NOT NULL,
    kind integer NOT NULL, sig text NOT NULL, content text NOT NULL, raw_json jsonb NOT NULL
);
CREATE INDEX ON baseline(pubkey,created_at DESC,id);
CREATE INDEX ON baseline(kind,created_at DESC,id);
CREATE TABLE residual (LIKE baseline INCLUDING ALL);
CREATE TABLE residual_binary (
    id bytea PRIMARY KEY CHECK(octet_length(id)=32),
    pubkey bytea NOT NULL CHECK(octet_length(pubkey)=32),
    created_at bigint NOT NULL, kind integer NOT NULL,
    sig bytea NOT NULL CHECK(octet_length(sig)=64), content text NOT NULL, raw_json jsonb NOT NULL
);
CREATE INDEX ON residual_binary(pubkey,created_at DESC,id);
CREATE INDEX ON residual_binary(kind,created_at DESC,id);

CREATE UNLOGGED TABLE source AS
WITH samples AS (
    SELECT n, n%100 AS bucket, encode(sha256(convert_to('event-'||n,'UTF8')),'hex') AS id,
           encode(sha256(convert_to('author-'||CASE WHEN n%100<25 THEN n%6 ELSE n%2400 END,'UTF8')),'hex') AS pubkey,
           encode(sha512(convert_to('signature-'||n,'UTF8')),'hex') AS sig,
           1796800000+n/12 AS created_at
    FROM generate_series(1,18000) n
), fields AS (
    SELECT n,id,pubkey,created_at,sig,
           CASE WHEN bucket<63 THEN 1 WHEN bucket<80 THEN 7 WHEN bucket<88 THEN 0
                WHEN bucket<94 THEN 3 WHEN bucket<98 THEN 9735 ELSE 10002 END AS kind,
           CASE WHEN bucket<63 THEN left(body,45+n%900) WHEN bucket<80 THEN '+' WHEN bucket<88 THEN
                jsonb_build_object('name','profile-'||n%2400,'about',left(body,95+n%400))::text
                WHEN bucket<94 THEN '' ELSE left(body,40+n%1200) END AS content,
           CASE WHEN bucket BETWEEN 88 AND 93 THEN followers ELSE
               jsonb_build_array(jsonb_build_array('e',id,'','reply'),jsonb_build_array('p',pubkey),
                                 jsonb_build_array('t','fixture'),jsonb_build_array('t','fixture'))
           END AS tags
    FROM samples
    CROSS JOIN LATERAL (
        SELECT string_agg(md5((samples.n+k)::text),' ' ORDER BY k) AS body
        FROM generate_series(1,1+samples.n%45) k
    ) words
    CROSS JOIN LATERAL (
        SELECT jsonb_agg(jsonb_build_array('p',repeat(md5((samples.n+k)::text),2)) ORDER BY k) AS followers
        FROM generate_series(1,1+CASE WHEN samples.n%211=0 THEN 300 ELSE samples.n%24 END) k
    ) contacts
)
SELECT n, id, pubkey, created_at, kind, sig, content,
       jsonb_build_object('id',id,'pubkey',pubkey,'created_at',created_at,'kind',kind,'sig',sig,
                          'content',content,'tags',tags) ||
       CASE WHEN n%23=0 THEN jsonb_build_object('extension',jsonb_build_array(NULL,'','extension')) ELSE '{}'::jsonb END
       AS raw_json
FROM fields;

CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO baseline SELECT id,pubkey,created_at,kind,sig,content,raw_json FROM source ORDER BY n;
SELECT 'baseline' AS layout, pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS initial_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO residual SELECT id,pubkey,created_at,kind,sig,content,
    raw_json-ARRAY['id','pubkey','created_at','kind','sig','content'] FROM source ORDER BY n;
SELECT 'residual' AS layout, pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS initial_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO residual_binary SELECT decode(id,'hex'),decode(pubkey,'hex'),created_at,kind,decode(sig,'hex'),content,
    raw_json-ARRAY['id','pubkey','created_at','kind','sig','content'] FROM source ORDER BY n;
SELECT 'residual_binary' AS layout, pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS initial_wal_bytes;

CREATE VIEW reconstructed AS
SELECT id, raw_json || jsonb_build_object('id',id,'pubkey',pubkey,'created_at',created_at,'kind',kind,'sig',sig,'content',content) AS payload FROM residual;
CREATE VIEW reconstructed_binary AS
SELECT encode(id,'hex') AS id, raw_json ||
       jsonb_build_object('id',encode(id,'hex'),'pubkey',encode(pubkey,'hex'),'created_at',created_at,
                          'kind',kind,'sig',encode(sig,'hex'),'content',content) AS payload FROM residual_binary;

DO $check$
BEGIN
    IF EXISTS (
        (SELECT id,raw_json FROM baseline EXCEPT TABLE reconstructed)
        UNION ALL (TABLE reconstructed EXCEPT SELECT id,raw_json FROM baseline)
        UNION ALL (SELECT id,raw_json FROM baseline EXCEPT TABLE reconstructed_binary)
        UNION ALL (TABLE reconstructed_binary EXCEPT SELECT id,raw_json FROM baseline)
    ) THEN
        RAISE EXCEPTION 'reconstructed canonical JSONB differs';
    END IF;
END
$check$;

SELECT relname AS layout,pg_relation_size(oid) AS heap_bytes,
       pg_indexes_size(oid) AS local_indexes_bytes,
       pg_total_relation_size(reltoastrelid) AS toast_and_toast_index_bytes,
       pg_total_relation_size(oid) AS total_bytes
FROM pg_class WHERE relnamespace=current_schema()::regnamespace
  AND relname IN ('baseline','residual','residual_binary') ORDER BY relname;

SELECT b.kind,count(*) AS records,round(avg(pg_column_size(b.raw_json))) AS baseline_jsonb_bytes,
       round(avg(pg_column_size(r.raw_json))) AS residual_jsonb_bytes
FROM baseline b JOIN residual r USING(id) GROUP BY b.kind ORDER BY records DESC;
