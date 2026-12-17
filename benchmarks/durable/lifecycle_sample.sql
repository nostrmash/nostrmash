-- Single 7 minute cohort. Bind :start as a timestamptz literal. EXPLAIN first.
-- Require index seeks on kind/time and all large point lookups. Stop at
-- pressure, spill, timeout or expired lease. Reject censored strata.
BEGIN READ ONLY;
SET LOCAL statement_timeout='2s';
SET LOCAL lock_timeout='150ms';
SET LOCAL temp_file_limit=0;
SET LOCAL max_parallel_workers_per_gather=0;
WITH source AS MATERIALIZED (
 SELECT e.* FROM unnest(ARRAY[
  0,1,3,4,5,6,7,8,9,11,16,20,21,22,1018,1059,1063,1068,1111,1311,1984,1985,9041,9321,
  9735,9802,10000,10001,10002,10003,10006,10007,10009,10012,10013,10015,10019,10030,10050,10051,10063,10102,
  30000,30002,30004,30005,30008,30009,30015,30023,30311,30315,34235,34236,39000,39001,39002,39003
 ]) k CROSS JOIN LATERAL (
 SELECT id,kind,pubkey,first_seen_at,created_at,compact_reply,pg_column_size(raw_json) raw_b,
        octet_length(content) content_b,
        CASE WHEN kind IN (1,1111) AND length(trim(content))>=40
             THEN sha256(convert_to(lower(trim(content)),'UTF8')) END fp,
        CASE WHEN kind IN (0,3,10002,30311) THEN
          sha256(convert_to(jsonb_build_array(content,raw_json->'tags')::text,'UTF8')) END body,
        CASE WHEN kind=3 THEN jsonb_array_length(raw_json->'tags') ELSE 0 END list_tags
 FROM events WHERE kind=k AND first_seen_at>=:start AND first_seen_at<:start+interval '7 minutes'
 ORDER BY first_seen_at,id LIMIT 401
 ) e LIMIT 1201
), priced AS MATERIALIZED (
 SELECT s.*,
   (SELECT count(*) FROM (SELECT 1 FROM applied_stat_deltas WHERE event_id=s.id LIMIT 33) x) receipts,
   (SELECT count(*) FROM (SELECT 1 FROM event_tags WHERE event_id=s.id LIMIT 513) x) tags,
   (SELECT count(*) FROM (SELECT 1 FROM event_relays WHERE event_id=s.id LIMIT 17) x) sightings,
   (SELECT min(relay_url) FROM (SELECT relay_url FROM event_relays WHERE event_id=s.id AND is_first_seen LIMIT 2) x) origin,
   EXISTS(SELECT FROM replaceable_event_purge WHERE event_id=s.id OFFSET 0) queued,
   EXISTS(SELECT FROM replaceable_state WHERE event_id=s.id OFFSET 0) winner,
   EXISTS(SELECT FROM trust_graph_snapshot WHERE pubkey=s.pubkey AND min_hops<=2 OFFSET 0) near_seed,
   EXISTS(SELECT FROM spam_accounts WHERE pubkey=s.pubkey OFFSET 0) flagged,
   CASE WHEN kind=1 THEN EXISTS(SELECT FROM thread_edges WHERE child_event_id=s.id OFFSET 0) ELSE false END reply,
   count(*) OVER (PARTITION BY kind,pubkey) burst,
   row_number() OVER (PARTITION BY kind,pubkey,body ORDER BY created_at,id) body_n
 FROM source s
), repeated AS (
 SELECT fp,count(*) n,count(distinct pubkey) authors FROM source WHERE fp IS NOT NULL GROUP BY fp
)
SELECT CASE WHEN grouping(origin)=1 THEN 'all' ELSE
       CASE origin
       WHEN 'wss://relay.primal.net' THEN 'C1' WHEN 'wss://nos.lol' THEN 'C2'
       WHEN 'wss://relay.momostr.pink' THEN 'C3' WHEN 'wss://nostr.mom' THEN 'C4'
       WHEN 'wss://relay.ditto.pub' THEN 'C5' WHEN 'wss://nostr.bitcoiner.social' THEN 'C6'
       WHEN 'wss://purplepag.es' THEN 'C7' WHEN 'wss://relay.mostro.network' THEN 'D1'
       WHEN 'wss://relay.shadowbip.com' THEN 'D2' ELSE 'other' END END bucket,
       kind,count(*) ids,count(distinct pubkey) authors,sum(raw_b) raw_b,sum(content_b) content_b,
       sum(sightings) sightings,sum(receipts) receipts,sum(tags) tags,sum(list_tags) list_tags,
       count(*) FILTER(WHERE queued) q,count(*) FILTER(WHERE winner) winners,
       count(*) FILTER(WHERE first_seen_at-to_timestamp(created_at)>interval '1 hour') old,
       count(*) FILTER(WHERE near_seed) near_seed,count(*) FILTER(WHERE burst>=5) busy,
       count(*) FILTER(WHERE flagged) flagged,count(*) FILTER(WHERE compact_reply) compact,
       count(*) FILTER(WHERE body IS NOT NULL AND body_n>1) repeated_body,
       count(*) FILTER(WHERE n>1) repeated_text,count(*) FILTER(WHERE r.authors>1) shared_text,
       count(*) FILTER(WHERE sightings=1) sole,count(*) FILTER(WHERE reply AND NOT near_seed) linked_far,
       count(*) FILTER(WHERE tags=513 OR receipts=33 OR sightings=17) clipped,
       sum(raw_b) FILTER(WHERE queued) q_bytes,
       count(*) FILTER(WHERE burst>=5 AND queued) busy_q,
       count(*) FILTER(WHERE queued AND body IS NOT NULL AND body_n>1) repeat_q
FROM priced p LEFT JOIN repeated r USING(fp)
GROUP BY GROUPING SETS ((kind),(origin,kind)) ORDER BY 1,2;
COMMIT;
