-- Re-read four closed five-minute buckets to pick up late provenance.
-- A large list contains at least 500 distinct signed contact public keys.
WITH bounds AS (
    SELECT date_bin(interval '5 minutes', now(), timestamptz 'epoch') AS stop
), large_lists AS MATERIALIZED (
    SELECT e.id, date_bin(interval '5 minutes', e.first_seen_at, timestamptz 'epoch') AS bucket
    FROM events AS e CROSS JOIN bounds
    WHERE e.kind = 3
      AND e.first_seen_at >= bounds.stop - interval '20 minutes'
      AND e.first_seen_at < bounds.stop
      AND (
          SELECT count(*)
          FROM (
              SELECT DISTINCT tag->>1 AS pubkey
              FROM jsonb_array_elements(CASE WHEN jsonb_typeof(e.raw_json->'tags') = 'array'
                                           THEN e.raw_json->'tags' ELSE '[]'::jsonb END) AS contact(tag)
              WHERE tag->>0 = 'p' AND jsonb_typeof(tag->1) = 'string'
                AND length(tag->>1) = 64 AND translate(tag->>1, '0123456789abcdef', '') = ''
              LIMIT 500
          ) AS contacts
      ) = 500
)
SELECT json_build_array(extract(epoch FROM l.bucket)::bigint, r.relay_url, count(*))
FROM large_lists AS l
LEFT JOIN event_relays AS r ON r.event_id = l.id AND r.is_first_seen
GROUP BY l.bucket, r.relay_url
UNION ALL
SELECT json_build_array(extract(epoch FROM bucket)::bigint, NULL, 0)
FROM bounds CROSS JOIN LATERAL generate_series(bounds.stop - interval '20 minutes',
     bounds.stop - interval '5 minutes', interval '5 minutes') AS bucket;
