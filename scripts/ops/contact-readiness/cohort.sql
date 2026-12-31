-- Host-only aggregate input. Keep digests private and never use as metric labels.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='2400ms';
SET LOCAL lock_timeout='125ms';
SET LOCAL temp_file_limit='32MB';
WITH g AS MATERIALIZED (
 SELECT pubkey,genuine_min_hops hop FROM trust_graph_snapshot LIMIT 125001
), l AS MATERIALIZED (
 SELECT pubkey FROM contact_lists_latest LIMIT 30001
), q AS MATERIALIZED (
 SELECT pubkey,attempts,last_complete_at FROM contact_list_crawl LIMIT 100001
), s AS MATERIALIZED (
 SELECT pubkey FROM trust_seeds WHERE is_active LIMIT 201
), members AS (
 SELECT pubkey,0 AS hop FROM s UNION ALL SELECT g.pubkey,g.hop FROM g
 WHERE g.hop BETWEEN 1 AND 3 AND NOT EXISTS(SELECT FROM s WHERE s.pubkey=g.pubkey)
), checked AS (
 SELECT (SELECT count(*) FROM g)<=125000 AND (SELECT count(*) FROM l)<=30000
    AND (SELECT count(*) FROM q)<=100000 AND (SELECT count(*) FROM s)<=200 AS ok
)
SELECT encode(sha256(convert_to(m.pubkey,'UTF8')),'hex'),m.hop,(l.pubkey IS NOT NULL)::int,
 (q.pubkey IS NOT NULL)::int,coalesce(q.attempts>0,false)::int,(q.last_complete_at IS NOT NULL)::int
FROM members m LEFT JOIN l USING(pubkey) LEFT JOIN q USING(pubkey) WHERE (SELECT ok FROM checked)
UNION ALL SELECT 'outside',-1,0,0,0,0 WHERE NOT (SELECT ok FROM checked)
UNION ALL SELECT encode(sha256(convert_to(pubkey,'UTF8')),'hex'),-1,(l.pubkey IS NOT NULL)::int,
 (q.pubkey IS NOT NULL)::int,coalesce(q.attempts>0,false)::int,(q.last_complete_at IS NOT NULL)::int
 FROM (SELECT pubkey FROM l UNION SELECT pubkey FROM q) outside
 LEFT JOIN l USING(pubkey) LEFT JOIN q USING(pubkey) WHERE NOT EXISTS(SELECT FROM members m WHERE m.pubkey=outside.pubkey);
COMMIT;
SELECT 'complete';
