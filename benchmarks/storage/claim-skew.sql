\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA claim_skew;
SET search_path = claim_skew;

CREATE TABLE codes (code smallint PRIMARY KEY, label text NOT NULL UNIQUE);
INSERT INTO codes VALUES
    (1,'profile_public_stats'), (2,'kind_activity'), (3,'event_attribute_daily'),
    (4,'author_activity_daily'), (5,'author_hourly_activity'), (6,'content_fingerprint'),
    (7,'author_media_daily'), (8,'author_hashtag_daily'), (9,'reaction_daily'),
    (10,'zap_economics'), (11,'tag_enrichment'), (12,'media_host');
CREATE TABLE wide (event_id text, projection text, applied_at timestamptz NOT NULL,
                   PRIMARY KEY (event_id,projection));
CREATE TABLE compact (event_id bytea CHECK(octet_length(event_id)=32),
                      projection smallint REFERENCES codes(code), applied_at timestamptz NOT NULL,
                      PRIMARY KEY (event_id,projection));
CREATE INDEX ON wide(applied_at);
CREATE INDEX ON compact(applied_at);

-- Distinct claims range from two to twelve. Cluster activity through the
-- operation mix, while leaving retained sources in the canonical text domain.
CREATE UNLOGGED TABLE source AS
SELECT n, encode(sha256(convert_to('event-'||n,'UTF8')),'hex') AS event_id,
       code, label, TIMESTAMPTZ '2026-12-01 00:00Z' + (n%7200)*interval '1 second' AS applied_at
FROM generate_series(1,33000) n CROSS JOIN codes
WHERE code <= CASE
    WHEN n%100<37 THEN 2 WHEN n%100<75 THEN 4 WHEN n%100<94 THEN 7 ELSE 12 END;
CREATE TABLE canonical (event_id text PRIMARY KEY);
INSERT INTO canonical SELECT event_id FROM source WHERE code=1 AND n%23<>0;

CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO wide SELECT event_id,label,applied_at FROM source ORDER BY n,code;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS wide_wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
INSERT INTO compact SELECT decode(event_id,'hex'),code,applied_at FROM source ORDER BY n,code;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS compact_wal_bytes;

-- Keep an explicit join across the hot and cold cohorts for every reversal.
CREATE PROCEDURE churn(cycle_no int)
LANGUAGE SQL
AS $cycle$
    DELETE FROM wide w USING source s WHERE (s.n%100 < 4 OR s.n%101=cycle_no)
      AND (w.event_id,w.projection)=(s.event_id,s.label);
    DELETE FROM compact c USING source s WHERE (s.n%100 < 4 OR s.n%101=cycle_no)
      AND (c.event_id,c.projection)=(decode(s.event_id,'hex'),s.code);
    INSERT INTO wide SELECT event_id,label,applied_at FROM source WHERE n%100<4 OR n%101=cycle_no
      ON CONFLICT DO NOTHING;
    INSERT INTO compact SELECT decode(event_id,'hex'),code,applied_at FROM source WHERE n%100<4 OR n%101=cycle_no
      ON CONFLICT DO NOTHING;
$cycle$;
SELECT command FROM generate_series(1,10) AS cycle_no
CROSS JOIN LATERAL (VALUES (1,format('CALL churn(%s)',cycle_no)),(2,'VACUUM wide, compact')) parts(ord,command)
ORDER BY cycle_no,ord
\gexec

SELECT count(*) AS claims,pg_total_relation_size('wide') AS wide_aged_bytes,
       pg_total_relation_size('compact')+pg_total_relation_size('codes') AS compact_aged_bytes FROM wide;

-- Intentionally break page boundaries between projections of one event. The
-- old text ordering and the new code ordering are distinct. Restart the old
-- cursor at cutover and never translate the old projection string in place.
CREATE TABLE sweep_cursor (event_id bytea NOT NULL, projection smallint NOT NULL);
INSERT INTO sweep_cursor VALUES (decode('','hex'),0);

CREATE PROCEDURE sweep()
LANGUAGE SQL
AS $sweep$
    WITH page AS MATERIALIZED (
        SELECT c.* FROM compact c
        WHERE (c.event_id,c.projection) > (SELECT event_id,projection FROM sweep_cursor)
        ORDER BY c.event_id,c.projection LIMIT 997
    ), removed AS (
        DELETE FROM compact c USING page p
        WHERE (c.event_id,c.projection,c.applied_at)=(p.event_id,p.projection,p.applied_at)
          AND c.applied_at < '2026-12-01 01:00Z'
          AND NOT EXISTS (SELECT FROM canonical e WHERE e.event_id=encode(p.event_id,'hex'))
    )
    UPDATE sweep_cursor SET (event_id,projection)=(SELECT event_id,projection FROM page
        ORDER BY event_id DESC,projection DESC LIMIT 1)
    WHERE EXISTS (SELECT FROM page);
$sweep$;

-- First rollback partway through the sweep. The resume cursor and claims
-- must agree because both are committed in the same transaction.
BEGIN;
CALL sweep();
ROLLBACK;
DO $cursor$
BEGIN
    IF (SELECT event_id FROM sweep_cursor) <> decode('','hex')
       OR (SELECT count(*) FROM wide) <> (SELECT count(*) FROM compact) THEN
        RAISE EXCEPTION 'rolled-back sweep published partial progress';
    END IF;
END
$cursor$;

ANALYZE canonical;
ANALYZE wide;
ANALYZE compact;
\timing on
SELECT count(*) FROM (SELECT event_id,projection FROM wide ORDER BY 1,2 LIMIT 997) w
WHERE NOT EXISTS (SELECT FROM canonical e WHERE e.event_id=w.event_id);
SELECT count(*) FROM (SELECT event_id,projection FROM compact ORDER BY 1,2 LIMIT 997) c
WHERE NOT EXISTS (SELECT FROM canonical e WHERE e.event_id=encode(c.event_id,'hex'));
\timing off

DO $finish$
BEGIN
    FOR i IN 1..((SELECT count(*) FROM source)/997+2) LOOP CALL sweep(); END LOOP;
    IF EXISTS (
        (SELECT event_id,projection,applied_at FROM wide w
         WHERE w.applied_at >= '2026-12-01 01:00Z' OR EXISTS (SELECT FROM canonical e WHERE e.event_id=w.event_id))
        EXCEPT
        (SELECT encode(c.event_id,'hex'),p.label,c.applied_at FROM compact c JOIN codes p ON p.code=c.projection)
    ) OR (SELECT count(*) FROM compact) <>
        (SELECT count(*) FROM wide w WHERE w.applied_at >= '2026-12-01 01:00Z'
         OR EXISTS (SELECT FROM canonical e WHERE e.event_id=w.event_id)) THEN
        RAISE EXCEPTION 'orphan cleanup was not equivalent after arbitrary pages and restart';
    END IF;
END
$finish$;
