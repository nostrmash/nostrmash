\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'storage_v2_bench' THEN
        RAISE EXCEPTION 'Use the disposable storage_v2_bench database';
    END IF;
END
$guard$;
SET search_path=relay_skew;
SET work_mem='512kB';
CREATE UNLOGGED TABLE analytics_fixture AS
SELECT u.url, repeat(md5((n%8000)::text),2) AS author, (n%11<3) AS trusted,
       (n%13) AS role, (n%31) AS age_days
FROM generate_series(1,180000) n JOIN url_dictionary u ON
u.relay_id=CASE WHEN n%100<25 THEN 1 ELSE 1+n%57 END;
ANALYZE analytics_fixture;

CREATE TEMP VIEW relay_wide_rollup AS
WITH scope AS MATERIALIZED (
    SELECT url,author,trusted,role FROM analytics_fixture WHERE age_days<21
)
SELECT url, count(DISTINCT author) AS participants,
       count(DISTINCT author) FILTER (WHERE trusted) AS trusted_participants,
       count(DISTINCT author) FILTER (WHERE role<3) AS selected_roles
FROM scope GROUP BY url;

CREATE TEMP VIEW relay_narrow_rollup AS
WITH scope AS MATERIALIZED (
    SELECT u.relay_id,f.author,f.trusted,f.role FROM analytics_fixture f JOIN url_dictionary u USING(url)
    WHERE f.age_days<21
), counts AS (
    SELECT relay_id,count(DISTINCT author) AS participants,
           count(DISTINCT author) FILTER (WHERE trusted) AS trusted_participants,
           count(DISTINCT author) FILTER (WHERE role<3) AS selected_roles
    FROM scope GROUP BY relay_id
)
SELECT u.url,c.participants,c.trusted_participants,c.selected_roles FROM counts c JOIN url_dictionary u USING(relay_id);

DO $parity$
BEGIN
    IF EXISTS (TABLE relay_wide_rollup EXCEPT TABLE relay_narrow_rollup)
       OR EXISTS (TABLE relay_narrow_rollup EXCEPT TABLE relay_wide_rollup) THEN
        RAISE EXCEPTION 'relay participant, trust or role counts differ';
    END IF;
END
$parity$;

-- Measure rewrite cost when the source still exposes URLs as text. No
-- changed group membership or extra persistent state is needed.
SELECT format('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) SELECT * FROM %I',name)
FROM generate_series(1,3) cycle CROSS JOIN (VALUES ('relay_wide_rollup',0),('relay_narrow_rollup',1)) v(name,i)
ORDER BY cycle,(i+cycle)%2
\gexec
