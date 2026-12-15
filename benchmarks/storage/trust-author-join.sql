\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA trust_author_join;
SET search_path=trust_author_join;

CREATE TABLE publication (generation bigint PRIMARY KEY);
INSERT INTO publication VALUES (1);
CREATE TABLE author_state (generation bigint, author text, min_hops integer, score double precision,
                          PRIMARY KEY(generation,author));
INSERT INTO author_state
SELECT 1, lpad(to_hex(n),64,'0'), CASE WHEN n%8<>0 THEN n%5 END, (n%1000)/1000.0
FROM generate_series(1,5000) n;

-- Candidate eligibility stays at note level. This experiment isolates the
-- cost of storing the author score and does not change expiration or spam.
CREATE TABLE notes (id text PRIMARY KEY, author text NOT NULL, created bigint NOT NULL, ranking bigint NOT NULL);
CREATE INDEX ON notes (created);
CREATE TABLE copied (id text PRIMARY KEY, author text NOT NULL, created bigint NOT NULL, ranking bigint NOT NULL,
                     min_hops integer, score double precision);
CREATE INDEX ON copied (created);
CREATE INDEX ON copied (author);
INSERT INTO notes
SELECT lpad(to_hex(n),64,'0'), lpad(to_hex(CASE WHEN n<=8000 THEN 1 ELSE 2+n%4999 END),64,'0'),
       (n*71)%86400,(n*37)%12000
FROM generate_series(1,60000) n;
INSERT INTO copied
SELECT n.*,a.min_hops,a.score FROM notes n JOIN author_state a ON a.author=n.author;
ANALYZE notes;
ANALYZE copied;
ANALYZE author_state;

CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
UPDATE copied SET score=.91 WHERE author=lpad(to_hex(1),64,'0');
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS copied_update_wal;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
UPDATE author_state SET score=.91 WHERE generation=1 AND author=lpad(to_hex(1),64,'0');
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS author_update_wal;

CREATE TEMP VIEW copied_rank AS
SELECT id,(min_hops IS NOT NULL AND min_hops<=3 AND coalesce(score,0)>=.5) AS trusted,ranking,created
FROM copied WHERE created>65000 ORDER BY trusted DESC,ranking DESC,created DESC,id LIMIT 80;
CREATE TEMP VIEW joined_rank AS
SELECT n.id,(a.min_hops IS NOT NULL AND a.min_hops<=3 AND coalesce(a.score,0)>=.5) AS trusted,n.ranking,n.created
FROM notes n CROSS JOIN publication p LEFT JOIN author_state a ON a.generation=p.generation AND a.author=n.author
WHERE n.created>65000 ORDER BY trusted DESC,n.ranking DESC,n.created DESC,n.id LIMIT 80;
DO $parity$
BEGIN
    IF (SELECT array_agg(id ORDER BY trusted DESC,ranking DESC,created DESC,id) FROM copied_rank)
       IS DISTINCT FROM
       (SELECT array_agg(id ORDER BY trusted DESC,ranking DESC,created DESC,id) FROM joined_rank) THEN
        RAISE EXCEPTION 'ranked page differs';
    END IF;
END
$parity$;

-- Warm and compare both variants in alternating order. Reader effects are
-- part of the decision, even for an almost free author publication.
SELECT format('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) SELECT * FROM %I',name)
FROM generate_series(1,5) cycle CROSS JOIN (VALUES ('copied_rank',0),('joined_rank',1)) v(name,i)
ORDER BY cycle,(i+cycle)%2
\gexec
