-- Aggregate a deterministic sample of bounded public canonical intake frames.
-- The four starts are UTC timestamptz variables selected before observation.
-- configured_relays is a private PostgreSQL array of configured relay URLs.
-- Relay sightings identify origins; runtime lane metrics measure actual attempts.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '1500ms';
SET LOCAL lock_timeout = '150ms';
SET LOCAL temp_file_limit = 0;
SET LOCAL max_parallel_workers_per_gather = 0;
\if :plan_only
EXPLAIN (COSTS OFF)
\endif
WITH bounded AS MATERIALIZED (
  SELECT w.cut, k.kind, e.id, e.pubkey, e.created_at, e.raw_json, e.content, e.first_seen_at,
         count(*) OVER (PARTITION BY w.cut,k.kind)=65 AS clipped
  FROM (VALUES (:'first'::timestamptz),(:'second'::timestamptz),
               (:'third'::timestamptz),(:'fourth'::timestamptz)) w(cut)
  CROSS JOIN (VALUES (0),(1),(3),(7),(10002),(30311)) k(kind)
  CROSS JOIN LATERAL (
    SELECT id,pubkey,created_at,raw_json,content,first_seen_at FROM events
    WHERE kind=k.kind AND first_seen_at>=w.cut AND first_seen_at<w.cut+interval '2 minutes'
    ORDER BY first_seen_at,id LIMIT 65
  ) e
), ranked AS MATERIALIZED (
  SELECT b.*, row_number() OVER (PARTITION BY cut,kind ORDER BY hashtextextended(id,:'seed'::bigint),id) AS pos
  FROM bounded b WHERE NOT coalesce((raw_json->'tags') @> '[["-"]]'::jsonb,false)
), s AS MATERIALIZED (
  SELECT r.cut,r.kind,r.id,r.pubkey,r.created_at,r.first_seen_at,r.clipped,
      pg_column_size(r.raw_json) AS canonical_bytes,
      CASE WHEN r.kind=1 AND length(trim(r.content))>=40 THEN md5(lower(trim(r.content))) END AS fp,
      CASE WHEN a.first_seen_at IS NULL OR a.first_seen_at>r.first_seen_at THEN 'unknown'
           WHEN a.first_seen_at>=r.first_seen_at-interval '1 day' THEN 'locally-new' ELSE 'known' END AS identity_age,
      CASE WHEN a.state IN ('tracked','strategic') THEN 'tracked-or-strategic'
           WHEN a.state IN ('trusted','meaningful') THEN 'qualified'
           ELSE 'other-or-unknown' END AS trust_proxy,
      CASE WHEN d.active IS NULL THEN 'unknown' WHEN d.active <= 3 THEN 'low'
           WHEN d.active <= 24 THEN 'medium' ELSE 'high' END AS activity,
      o.configured,o.registry_other,o.other,o.total AS relay_sightings,
      EXISTS (SELECT FROM replaceable_event_purge q WHERE q.event_id=r.id OFFSET 0) AS queued_revision,
      EXISTS (SELECT FROM spam_accounts z WHERE z.pubkey=r.pubkey OFFSET 0) AS account_flag,
      EXISTS (SELECT FROM creator_age_replay_targets c WHERE c.event_id=r.id OFFSET 0) AS creator_marker,
      (SELECT count(*) FROM (SELECT FROM applied_stat_deltas h WHERE h.event_id=r.id LIMIT 33) x) AS effects
  FROM ranked r
  LEFT JOIN account_states a ON a.pubkey=r.pubkey
  LEFT JOIN LATERAL (
    SELECT sum(post_count) AS active FROM author_activity_daily y
    WHERE y.pubkey=r.pubkey AND y.activity_date BETWEEN (r.cut AT TIME ZONE 'UTC')::date-7 AND (r.cut AT TIME ZONE 'UTC')::date-1
  ) d ON true
  CROSS JOIN LATERAL (
    SELECT count(*) AS total,
      count(*) FILTER(WHERE v.relay_url=ANY(:'configured_relays'::text[])) AS configured,
      count(*) FILTER(WHERE NOT v.relay_url=ANY(:'configured_relays'::text[]) AND g.admission_state IN ('active','pinned')) AS registry_other,
      count(*) FILTER(WHERE NOT v.relay_url=ANY(:'configured_relays'::text[]) AND coalesce(g.admission_state NOT IN ('active','pinned'),true)) AS other
    FROM (SELECT relay_url FROM event_relays p WHERE p.event_id=r.id LIMIT 17) v
    LEFT JOIN relay_registry g ON g.normalized_url=v.relay_url
  ) o
  WHERE r.pos<=16
), repeats AS MATERIALIZED (
  SELECT cut,fp,count(*) AS repeated,count(DISTINCT pubkey) AS actors
  FROM s WHERE fp IS NOT NULL GROUP BY cut,fp
)
SELECT to_char(s.cut AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI'),s.kind,identity_age,activity,trust_proxy,
       count(*) AS event_ids,count(DISTINCT pubkey) AS actor_ids,
       sum(canonical_bytes),sum(relay_sightings),sum(configured),sum(registry_other),sum(other),sum(effects),
       count(*) FILTER(WHERE creator_marker),count(*) FILTER(WHERE queued_revision),count(*) FILTER(WHERE account_flag),
       count(*) FILTER(WHERE repeats.repeated>1),count(*) FILTER(WHERE repeats.actors>1),
       count(*) FILTER(WHERE clipped),count(*) FILTER(WHERE relay_sightings=17 OR effects=33)
FROM s LEFT JOIN repeats ON (s.cut,s.fp)=(repeats.cut,repeats.fp)
GROUP BY s.cut,s.kind,identity_age,activity,trust_proxy
ORDER BY s.cut,s.kind,identity_age,activity,trust_proxy;
ROLLBACK;
