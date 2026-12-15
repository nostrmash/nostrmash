\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA trust_latest_benchmark;
SET search_path = trust_latest_benchmark;
CREATE TABLE current_state (
    pubkey TEXT PRIMARY KEY, min_hops INTEGER, is_seed BOOLEAN NOT NULL,
    score DOUBLE PRECISION, rank BIGINT, source_run_id BIGINT,
    computed_at TIMESTAMPTZ, updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON current_state(rank) WHERE rank IS NOT NULL;
CREATE INDEX ON current_state(min_hops ASC,pubkey ASC) WHERE min_hops IS NOT NULL;
CREATE TABLE merge_state (LIKE current_state INCLUDING ALL);
INSERT INTO current_state
SELECT lpad(to_hex(n),64,'0'), CASE WHEN n%5<>0 THEN n%5 END, n<=10,
       CASE WHEN n%3<>0 THEN 1.0/n END, CASE WHEN n%3<>0 THEN n END, 1,
       TIMESTAMPTZ '2026-12-01 00:00Z', TIMESTAMPTZ '2026-12-01 00:00Z'
FROM generate_series(1,50000) n;
INSERT INTO merge_state SELECT * FROM current_state;
-- A score publication with changed ranks and a few missing or new members.
-- Retain exact timestamps instead of changing the reader contract.
CREATE UNLOGGED TABLE next_state AS
SELECT lpad(to_hex(n),64,'0') AS pubkey, CASE WHEN n%5<>0 THEN n%5 END AS min_hops,
       n<=10 AS is_seed, CASE WHEN n%3<>0 THEN 1.0/(50030-n) END AS score,
       CASE WHEN n%3<>0 THEN 50030-n END AS rank, 2 AS source_run_id,
       TIMESTAMPTZ '2026-12-01 01:00Z' AS computed_at, TIMESTAMPTZ '2026-12-01 01:00Z' AS updated_at
FROM generate_series(30,50029) n;
ANALYZE current_state;
ANALYZE merge_state;
ANALYZE next_state;
\timing on
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
BEGIN;
DELETE FROM current_state;
INSERT INTO current_state SELECT * FROM next_state;
COMMIT;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS delete_insert_wal;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS start \gset
MERGE INTO merge_state t USING next_state n ON t.pubkey=n.pubkey
WHEN MATCHED THEN UPDATE SET min_hops=n.min_hops,is_seed=n.is_seed,
    score=n.score,rank=n.rank,source_run_id=n.source_run_id,
    computed_at=n.computed_at,updated_at=n.updated_at
WHEN NOT MATCHED BY SOURCE THEN DELETE
WHEN NOT MATCHED BY TARGET THEN INSERT VALUES(n.pubkey,n.min_hops,n.is_seed,n.score,n.rank,
    n.source_run_id,n.computed_at,n.updated_at);
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'start') AS merge_wal;
\timing off
DO $parity$
BEGIN
    IF EXISTS (TABLE current_state EXCEPT TABLE merge_state)
       OR EXISTS (TABLE merge_state EXCEPT TABLE current_state) THEN
        RAISE EXCEPTION 'latest state differs';
    END IF;
END
$parity$;
SELECT pg_total_relation_size('current_state') AS delete_insert_allocated,
       pg_total_relation_size('merge_state') AS merge_allocated;
