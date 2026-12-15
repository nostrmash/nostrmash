\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA scoped_tags;
SET search_path = scoped_tags;
CREATE TABLE baseline (
    event_id text, tag_index integer, value_index integer, tag_name text NOT NULL, value text NOT NULL,
    PRIMARY KEY (event_id, tag_index, value_index)
);
CREATE INDEX ON baseline (tag_name, value);
CREATE INDEX ON baseline (value, event_id) WHERE tag_name='p' AND value_index=0;
CREATE TABLE selected (LIKE baseline INCLUDING ALL);
CREATE UNLOGGED TABLE source AS
SELECT repeat(md5(i::text),2) AS event_id, d.pos AS tag_index, n-1 AS value_index,
       d.name AS tag_name,
       CASE n WHEN 1 THEN repeat(md5((i%900)::text),2)
              WHEN 2 THEN 'wss://relay-'||(i%40)||'.fixture.invalid'
              ELSE 'reply' END AS value,
       CASE WHEN i%100<55 THEN 1 WHEN i%100<75 THEN 7 WHEN i%100<89 THEN 9735
            WHEN i%100<97 THEN 6 WHEN i%100<99 THEN 10001 ELSE 30023 END AS kind
FROM generate_series(1,14000) AS e(i)
CROSS JOIN (VALUES (0,'e'),(1,'p'),(2,'d'),(3,'a'),(4,'t'),(5,'summary')) AS d(pos,name)
CROSS JOIN LATERAL generate_series(1, CASE WHEN d.pos < 2 AND i%5<>0 THEN 3 WHEN i%23=0 THEN 2 ELSE 1 END) n;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO baseline SELECT event_id,tag_index,value_index,tag_name,value FROM source ORDER BY event_id,tag_index,value_index;
SELECT 'full' AS variant,pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS initial_wal;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO selected
SELECT event_id,tag_index,value_index,tag_name,value FROM source
WHERE value_index=0 OR kind=1 OR (kind=10001 AND tag_name='e') OR tag_name NOT IN ('d','e','p')
ORDER BY event_id,tag_index,value_index;
SELECT 'scoped' AS variant,pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS initial_wal;

CREATE VIEW needed AS
SELECT event_id,tag_index,value_index,tag_name,value FROM source
WHERE value_index=0 OR kind=1 OR (kind=10001 AND tag_name='e') OR tag_name NOT IN ('d','e','p');
DO $parity$
BEGIN
    IF EXISTS ((TABLE needed EXCEPT TABLE selected) UNION ALL (TABLE selected EXCEPT TABLE needed)) THEN
        RAISE EXCEPTION 'a required positional value changed';
    END IF;
    IF EXISTS (
        (SELECT event_id,value FROM baseline WHERE tag_name='p' AND value_index=0
         EXCEPT SELECT event_id,value FROM selected WHERE tag_name='p' AND value_index=0)
        UNION ALL
        (SELECT event_id,value FROM selected WHERE tag_name='p' AND value_index=0
         EXCEPT SELECT event_id,value FROM baseline WHERE tag_name='p' AND value_index=0)
    ) THEN
        RAISE EXCEPTION 'mention or DM lookup disagrees';
    END IF;
END
$parity$;
SELECT 'full' AS variant, count(*) AS rows,pg_total_relation_size('baseline') AS allocated_bytes FROM baseline
UNION ALL SELECT 'scoped',count(*),pg_total_relation_size('selected') FROM selected;
