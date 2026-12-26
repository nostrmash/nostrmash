-- psql -X -v first_day=2026-12-25 -v last_day=2026-12-25 -f scripts/ops/check-ecosystem-daily-gaps.sql
-- Up to 35 completed UTC days. A missing marker requires a separate source audit.
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL statement_timeout = '15s';

SELECT (:'last_day'::date - :'first_day'::date BETWEEN 0 AND 34
        AND :'last_day'::date < CURRENT_DATE) AS valid_window \gset
\if :valid_window
WITH days AS (
    SELECT :'first_day'::date + i AS day
    FROM generate_series(0, :'last_day'::date - :'first_day'::date) i
)
SELECT d.day, m.computed_at,
       CASE WHEN m.day IS NULL THEN 'missing_marker' ELSE 'marked' END AS status,
       (SELECT count(*) FROM relay_propagation_daily p WHERE p.day = d.day) AS propagation_rows,
       (SELECT count(*) FROM relay_overlap_daily o WHERE o.day = d.day) AS overlap_rows
FROM days d
LEFT JOIN ecosystem_daily_rollup m ON m.day = d.day
ORDER BY d.day;
\else
\echo 'Provide a range of 1–35 completed UTC days'
-- Raise an error so automated callers receive a failing exit status.
SELECT 1 / 0;
\endif

COMMIT;
