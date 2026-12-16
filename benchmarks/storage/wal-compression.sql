\set ON_ERROR_STOP on

DO $guard$
BEGIN
    IF current_database() <> 'wal_compression_bench' OR current_setting('full_page_writes') <> 'on' THEN
        RAISE EXCEPTION 'Use the dedicated benchmark database with full-page writes enabled';
    END IF;
END
$guard$;

CREATE SCHEMA compression_fixture;
SET search_path = compression_fixture, public;

CREATE TABLE edges (
    followed_pubkey text NOT NULL,
    follower_pubkey text NOT NULL,
    source_event_id text NOT NULL,
    contact_list_created_at bigint NOT NULL,
    derivation_version integer NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (followed_pubkey, follower_pubkey)
);
CREATE INDEX ON edges (followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey);
CREATE INDEX ON edges (follower_pubkey);
CREATE INDEX ON edges (follower_pubkey, followed_pubkey);
CREATE INDEX ON edges (source_event_id);
CREATE TABLE profiles (
    pubkey text PRIMARY KEY,
    followers bigint NOT NULL,
    replies bigint NOT NULL,
    reactions bigint NOT NULL,
    profile_score numeric NOT NULL,
    counters jsonb NOT NULL,
    updated_at timestamptz NOT NULL
);
CREATE TABLE speakers AS
SELECT n, encode(sha256(convert_to('author-' || n, 'UTF8')), 'hex') AS pubkey,
       encode(sha256(convert_to('signing-event-' || n, 'UTF8')), 'hex') AS event_id
FROM generate_series(1, 12000) n;

CREATE PROCEDURE seed()
LANGUAGE SQL
AS $seed$
    TRUNCATE edges, profiles;
    INSERT INTO edges
    SELECT encode(sha256(convert_to('target-' || (k + n % 17), 'UTF8')), 'hex'),
           pubkey, event_id, n, 1, '2026-01-01 00:00:00+00'
    FROM speakers
    CROSS JOIN LATERAL generate_series(1, CASE WHEN n % 257 = 0 THEN 150 WHEN n % 13 = 0 THEN 28 ELSE 8 END) k;
    INSERT INTO profiles
    SELECT pubkey, n % 537, n % 20, n % 89, n % 920 / 100.0,
           jsonb_build_object('received',n % 22,'sent',n % 12,'published',n % 8),
           '2026-01-01 00:00:00+00' FROM speakers;
$seed$;

CREATE TABLE measurement (
    codec text,
    trial int,
    workload text,
    rows_replaced bigint,
    wal_bytes bigint,
    elapsed_ms numeric,
    digest bigint
);

CREATE PROCEDURE measure(codec text, trial int, workload text)
LANGUAGE plpgsql
AS $measure$
DECLARE
    start_lsn pg_lsn;
    lsn_end pg_lsn;
    started_at timestamptz;
    elapsed numeric;
    count_rows bigint;
    checksum bigint;
BEGIN
    PERFORM set_config('wal_compression', codec, true);
    start_lsn := pg_current_wal_insert_lsn();
    started_at := clock_timestamp();
    IF workload = 'replace_graph' THEN
        DELETE FROM edges e USING speakers s WHERE e.follower_pubkey = s.pubkey AND s.n % 9 = 2;
        GET DIAGNOSTICS count_rows = ROW_COUNT;
        INSERT INTO edges
        SELECT encode(sha256(convert_to('target-' || (k + n % 17), 'UTF8')), 'hex'),
               pubkey, encode(sha256(convert_to('replacement-' || event_id, 'UTF8')), 'hex'),
               n + 20000, 1, '2026-01-02 00:00:00+00'
        FROM speakers CROSS JOIN LATERAL generate_series(1,
            CASE WHEN n % 257 = 0 THEN 155 WHEN n % 13 = 0 THEN 25 ELSE 9 END) k
        WHERE n % 9 = 2;
    ELSE
        UPDATE profiles p
        SET followers = p.followers + 1, reactions = p.reactions + 2,
            updated_at = '2026-01-02 00:00:00+00'
        FROM speakers s WHERE p.pubkey = s.pubkey AND s.n % 5 = 0;
        GET DIAGNOSTICS count_rows = ROW_COUNT;
    END IF;
    elapsed := extract(epoch FROM clock_timestamp() - started_at) * 1000;
    lsn_end := pg_current_wal_insert_lsn();
    IF workload = 'replace_graph' THEN
        SELECT bit_xor(hashtextextended(e::text,0)) INTO checksum FROM edges e;
    ELSE
        SELECT bit_xor(hashtextextended(p::text,0)) INTO checksum FROM profiles p;
    END IF;
    INSERT INTO measurement VALUES
        (codec, trial, workload, count_rows, pg_wal_lsn_diff(lsn_end, start_lsn), elapsed, checksum);
END
$measure$;

-- Each case starts with the same rows and index definitions and runs just after
-- a checkpoint. Rotate the codec order to expose filesystem and runner noise.
SELECT statement FROM generate_series(1,4) trial
CROSS JOIN (VALUES (0,'off'),(1,'lz4'),(2,'zstd')) codecs(codec_index,codec)
CROSS JOIN (VALUES ('replace_graph'),('repair_profile')) workloads(workload)
CROSS JOIN LATERAL (VALUES (0,'CALL seed()'),(1,'VACUUM (ANALYZE) edges, profiles'),(2,'CHECKPOINT'),
                           (3,format('CALL measure(%L,%s,%L)', codec, trial, workload))) steps(step, statement)
ORDER BY trial, workload, (codec_index + trial) % 3, step
\gexec

DO $verify$
BEGIN
    IF EXISTS (SELECT 1 FROM measurement GROUP BY workload
               HAVING count(*) <> 12 OR count(DISTINCT rows_replaced) <> 1 OR count(DISTINCT digest) <> 1) THEN
        RAISE EXCEPTION 'Compression changed the measured workload or output';
    END IF;
END
$verify$;
TABLE measurement ORDER BY workload, trial, codec;
SELECT workload, codec, sum(wal_bytes) AS wal_bytes,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY elapsed_ms)::numeric, 2) AS median_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY elapsed_ms)::numeric, 2) AS p95_ms
FROM measurement GROUP BY workload,codec ORDER BY workload,codec;
