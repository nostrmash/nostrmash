\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
CREATE SCHEMA claim_packed;
SET search_path=claim_packed;

CREATE UNLOGGED TABLE source AS
SELECT n,code,decode(event_id,'hex') AS event_key,applied_at FROM claim_skew.source;
CREATE TABLE independent (
    event_key bytea NOT NULL, projection_code smallint NOT NULL, applied_at timestamptz NOT NULL,
    PRIMARY KEY(event_key,projection_code)
);
CREATE INDEX ON independent(applied_at);
CREATE TABLE packed (
    event_key bytea PRIMARY KEY, applied_times timestamptz[] NOT NULL,
    CHECK (cardinality(applied_times)=12)
);

-- Store the distinct applied_at of each projection. A bitmask alone cannot
-- represent the age checks. No global age index is added to packed here:
-- measuring the cost of the missing covering lookup is part of the probe.
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO independent SELECT event_key,code,applied_at FROM source ORDER BY n,code;
SELECT 'initial independent' AS workload,pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
INSERT INTO packed
SELECT s.event_key,array_agg(claim.applied_at ORDER BY slot.code)
FROM (SELECT DISTINCT event_key FROM source) s
CROSS JOIN generate_series(1,12) AS slot(code)
LEFT JOIN source claim ON claim.event_key=s.event_key AND claim.code=slot.code
GROUP BY s.event_key;
SELECT 'initial packed' AS workload,pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS wal_bytes;

CREATE PROCEDURE churn(layout text, cycle int)
LANGUAGE plpgsql
AS $churn$
BEGIN
    -- Change a single projection. Independent workers should contend on
    -- different keys in the control and the same event row in the packed case.
    IF layout = 'independent' THEN
        DELETE FROM independent i USING source s
        WHERE s.code=2 AND (s.n%100<4 OR s.n%101=cycle) AND (i.event_key,i.projection_code)=(s.event_key,s.code);
        INSERT INTO independent
        SELECT event_key,code,applied_at FROM source WHERE code=2 AND (n%100<4 OR n%101=cycle)
        ON CONFLICT DO NOTHING;
    ELSIF layout = 'packed' THEN
        UPDATE packed p SET applied_times[2]=NULL FROM source s
        WHERE s.code=2 AND (s.n%100<4 OR s.n%101=cycle) AND p.event_key=s.event_key AND p.applied_times[2] IS NOT NULL;
        UPDATE packed p SET applied_times[2]=s.applied_at FROM source s
        WHERE s.code=2 AND (s.n%100<4 OR s.n%101=cycle) AND p.event_key=s.event_key AND p.applied_times[2] IS NULL;
    ELSE
        RAISE EXCEPTION 'unknown layout';
    END IF;
END
$churn$;

CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
SELECT format('CALL churn(%L,%s)','independent',i) FROM generate_series(1,8) i
\gexec
SELECT 'aged independent' AS workload,pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS wal_bytes;
CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS started \gset
SELECT format('CALL churn(%L,%s)','packed',i) FROM generate_series(1,8) i
\gexec
SELECT 'aged packed' AS workload,pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'started') AS wal_bytes;

CREATE VIEW unpacked AS
SELECT event_key,slot.code::smallint AS projection_code,applied_times[slot.code] AS applied_at
FROM packed CROSS JOIN generate_series(1,12) AS slot(code) WHERE applied_times[slot.code] IS NOT NULL;
DO $check$
BEGIN
    IF EXISTS ((TABLE independent EXCEPT TABLE unpacked) UNION ALL (TABLE unpacked EXCEPT TABLE independent)) THEN
        RAISE EXCEPTION 'packed timestamps or reversal semantics differ';
    END IF;
END
$check$;

SELECT pg_total_relation_size('independent') AS independent_bytes,pg_total_relation_size('packed') AS packed_bytes;
EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) SELECT count(*) FROM independent WHERE applied_at<'2026-12-01 00:01Z';
EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) SELECT count(*) FROM unpacked WHERE applied_at<'2026-12-01 00:01Z';
