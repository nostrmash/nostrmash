\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA claim_key_benchmark;
SET search_path = claim_key_benchmark;
CREATE TABLE projections (code smallint PRIMARY KEY, name text NOT NULL UNIQUE);
INSERT INTO projections
VALUES (1, 'profile_public_stats'), (2, 'note_discovery_stats'),
       (3, 'author_activity_daily'), (4, 'reaction_received_count');
CREATE TABLE text_claims (event_id text NOT NULL, projection text NOT NULL,
                          applied_at timestamptz NOT NULL, PRIMARY KEY (event_id,projection));
CREATE TABLE code_claims (event_id text NOT NULL, projection smallint NOT NULL REFERENCES projections(code),
                          applied_at timestamptz NOT NULL, PRIMARY KEY (event_id,projection));
CREATE TABLE binary_claims (event_id bytea NOT NULL CHECK(octet_length(event_id)=32),
                            projection smallint NOT NULL REFERENCES projections(code),
                            applied_at timestamptz NOT NULL, PRIMARY KEY(event_id,projection));
CREATE INDEX ON text_claims (applied_at);
CREATE INDEX ON code_claims (applied_at);
CREATE INDEX ON binary_claims (applied_at);
CREATE UNLOGGED TABLE source AS
SELECT encode(sha256(convert_to('event-'||n,'UTF8')),'hex') AS event_id,
       n, p.code, p.name, TIMESTAMPTZ '2026-12-01 00:00Z' + (n % 7200) * interval '1 second' AS applied_at
FROM generate_series(1,50000) n CROSS JOIN projections p;

\timing on
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO text_claims SELECT event_id,name,applied_at FROM source ORDER BY n,code;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS text_wal;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO code_claims SELECT event_id,code,applied_at FROM source ORDER BY n,code;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS codes_wal;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO binary_claims SELECT decode(event_id,'hex'),code,applied_at FROM source ORDER BY n,code;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS binary_wal;
\timing off

WITH layouts(rel) AS (
    VALUES ('text_claims'::regclass), ('code_claims'::regclass), ('binary_claims'::regclass), ('projections'::regclass)
)
SELECT rel, pg_relation_size(rel) AS heap_bytes, pg_indexes_size(rel) AS index_bytes,
       pg_total_relation_size(rel) AS total_bytes FROM layouts;

DO $parity$
BEGIN
    IF (SELECT count(*) FROM source) <> (SELECT count(*) FROM binary_claims)
       OR (SELECT count(*) FROM source) <> (SELECT count(*) FROM code_claims)
       OR EXISTS (
           SELECT FROM text_claims t JOIN projections p ON p.name=t.projection
           WHERE NOT EXISTS (SELECT FROM binary_claims b WHERE b.event_id=decode(t.event_id,'hex')
                             AND b.projection=p.code AND b.applied_at=t.applied_at)
              OR NOT EXISTS (SELECT FROM code_claims c WHERE c.event_id=t.event_id
                             AND c.projection=p.code AND c.applied_at=t.applied_at)
       ) THEN
        RAISE EXCEPTION 'claim layouts differ';
    END IF;
END
$parity$;

-- Reversal and retry churn exercise reusable pages at a fixed population.
-- One run is a direction check. Repeat in independent databases for selection.
CREATE PROCEDURE churn_claims(cycle_no int)
LANGUAGE SQL
AS $cycle$
    DELETE FROM text_claims t USING source s WHERE s.n % 50 = cycle_no AND (s.event_id,s.name)=(t.event_id,t.projection);
    DELETE FROM code_claims c USING source s WHERE s.n % 50 = cycle_no AND (s.event_id,s.code)=(c.event_id,c.projection);
    DELETE FROM binary_claims b USING source s WHERE s.n % 50 = cycle_no AND (decode(s.event_id,'hex'),s.code)=(b.event_id,b.projection);

    INSERT INTO text_claims
    SELECT event_id,name,applied_at FROM source WHERE n % 50 = cycle_no ORDER BY n,code ON CONFLICT DO NOTHING;
    INSERT INTO code_claims
    SELECT event_id,code,applied_at FROM source WHERE n % 50 = cycle_no ORDER BY n,code ON CONFLICT DO NOTHING;
    INSERT INTO binary_claims
    SELECT decode(event_id,'hex'),code,applied_at FROM source WHERE n % 50 = cycle_no ORDER BY n,code ON CONFLICT DO NOTHING;
$cycle$;

SELECT command
FROM generate_series(1,7) AS cycle_no
CROSS JOIN LATERAL (VALUES (1, format('CALL churn_claims(%s)', cycle_no)),
                           (2, 'VACUUM text_claims, code_claims, binary_claims')) AS steps(ord,command)
ORDER BY cycle_no,ord
\gexec

SELECT pg_total_relation_size('text_claims') AS aged_text_bytes,
       pg_total_relation_size('code_claims') + pg_total_relation_size('projections') AS aged_codes_bytes,
       pg_total_relation_size('binary_claims') + pg_total_relation_size('projections') AS aged_binary_bytes;

-- Keep canonical events in text during a selective claims migration. Match
-- by converting the bounded claim page and retain the canonical PK lookup.
CREATE TABLE canonical_keys (event_id text PRIMARY KEY);
INSERT INTO canonical_keys SELECT event_id FROM source WHERE code=1 AND n%7<>0;
ANALYZE canonical_keys;
ANALYZE text_claims;
ANALYZE binary_claims;
CREATE TEMP VIEW text_page AS
SELECT c.event_id,c.projection FROM (
    SELECT event_id,projection FROM text_claims ORDER BY event_id,projection LIMIT 5000
) c WHERE NOT EXISTS (SELECT FROM canonical_keys e WHERE e.event_id=c.event_id);
CREATE TEMP VIEW binary_page AS
SELECT encode(c.event_id,'hex') AS event_id,p.name AS projection FROM (
    SELECT event_id,projection FROM binary_claims
    ORDER BY event_id,projection LIMIT 5000
) c JOIN projections p ON p.code=c.projection
WHERE NOT EXISTS (SELECT FROM canonical_keys e WHERE e.event_id=encode(c.event_id,'hex'));

-- Stable code order need not match projection-name order. These fixtures
-- deliberately use a page size divisible by the number of claims per event;
-- mixed-version upgrades must translate or restart the durable cursor.
DO $parity$
BEGIN
    IF EXISTS (TABLE text_page EXCEPT TABLE binary_page)
       OR EXISTS (TABLE binary_page EXCEPT TABLE text_page) THEN
        RAISE EXCEPTION 'bounded orphan page differs';
    END IF;
END
$parity$;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) SELECT count(*) FROM text_page;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) SELECT count(*) FROM binary_page;
