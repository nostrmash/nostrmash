\set ON_ERROR_STOP on
-- Run in a read-only session with statement, lock and spill limits.
-- Sum the count and edge columns across pages per cohort and scenario.
-- A same-degree replacement writes both snapshots. Exclude empty
-- predecessors as the current refresh selector does. This is a shape
-- comparison only. Due dates, changed tags and history can still defer.
-- JSONB text is a proxy for signed bytes. These are offline alternatives only.
SET work_mem='12MB';
SELECT format($page$
WITH page AS MATERIALIZED (
 SELECT c.pubkey,c.event_id,jsonb_array_length(c.contacts_json) n
 FROM contact_lists_latest c
 WHERE pubkey>=%L ORDER BY pubkey LIMIT 96
), dimensions AS (
 SELECT p.pubkey,p.n,octet_length(e.raw_json::text) bytes,
        coalesce((SELECT sum(jsonb_array_length(t)) FROM jsonb_array_elements(e.raw_json->'tags') t WHERE jsonb_typeof(t)='array'),0) tag_values,
        coalesce(s.note_count>0,false) active,
        coalesce(r.rank<=100,false) ranked
 FROM page p
 CROSS JOIN LATERAL (SELECT raw_json FROM events WHERE id=p.event_id and kind=3 AND pubkey=p.pubkey LIMIT 1) e
 LEFT JOIN profile_public_stats s USING(pubkey)
 LEFT JOIN trust_scores_global r USING(pubkey)
)
SELECT category,cap,byte_cap,tag_cap,count(*),count(*) filter(where n<=cap AND bytes<=byte_cap AND tag_values<=tag_cap),
coalesce(sum(n) filter(where n<=cap AND bytes<=byte_cap AND tag_values<=tag_cap),0),sum(n),
count(*) filter(where n<=cap AND tag_values> tag_cap),
count(*) filter(where n>0 AND 2*n<=cap AND bytes<=byte_cap AND tag_values<=tag_cap) same_degree,
count(*) filter(where n>0 AND n<=cap AND 2*n>cap AND bytes<=byte_cap AND tag_values<=tag_cap) first_only
FROM dimensions
CROSS JOIN (VALUES (64,24576,256),(128,24576,256),(128,49152,512),(256,98304,1024)) options(cap,byte_cap,tag_cap)
CROSS JOIN LATERAL (VALUES ('all',true),('active',active),('ranked',ranked)) cohorts(category,included)
WHERE included GROUP BY 1,2,3,4;
SELECT pg_sleep(0.1);
$page$, pubkey)
FROM (SELECT pubkey,row_number() over(order by pubkey) n FROM contact_lists_latest ORDER BY pubkey LIMIT 5000) p WHERE (n-1)%96=0
\gexec
