-- Second, independent check on the public-text stratum. Never return text or keys.
BEGIN READ ONLY;
SET LOCAL statement_timeout='2s';
SET LOCAL lock_timeout='150ms';
SET LOCAL temp_file_limit=0;
SET LOCAL max_parallel_workers_per_gather=0;
WITH source AS MATERIALIZED (
 SELECT e.* FROM unnest(ARRAY[0,3,6,9,12,15,18,20]) h
 CROSS JOIN unnest(ARRAY[1,1111]) k
 CROSS JOIN LATERAL (
   SELECT id,pubkey,kind,content,compact_reply FROM events
   WHERE kind=k AND first_seen_at>=timestamptz '2026-12-17 00:11Z'+h*interval '1h'
    AND first_seen_at<timestamptz '2026-12-17 00:18Z'+h*interval '1h'
   ORDER BY first_seen_at,id LIMIT 100
 ) e
), normalized AS (
 SELECT id,kind,pubkey,compact_reply,
 trim(regexp_replace(regexp_replace(lower(content),
   '(https?://[^[:space:]]+|nostr:(npub|nprofile|note|nevent)1[a-z0-9]+)',' ','g'),
   '[[:space:]]+',' ','g')) clean FROM source
), judged AS (
 SELECT kind,id,pubkey,compact_reply,length(clean)>=40 eligible,
 count(*) OVER (PARTITION BY sha256(convert_to(clean,'UTF8'))) copies,
 min(pubkey) OVER (PARTITION BY sha256(convert_to(clean,'UTF8'))) <>
 max(pubkey) OVER (PARTITION BY sha256(convert_to(clean,'UTF8'))) multi
 FROM normalized
)
SELECT kind,count(*),count(distinct pubkey),count(*) FILTER(WHERE eligible),
 count(*) FILTER(WHERE eligible AND copies>1), count(*) FILTER(WHERE eligible AND multi),
 count(*) FILTER(WHERE compact_reply),count(*) FILTER(WHERE eligible AND copies>1 AND compact_reply)
FROM judged GROUP BY kind;
COMMIT;
