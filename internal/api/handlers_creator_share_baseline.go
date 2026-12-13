package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"
)

type shareBaseline struct {
	Share   string   `json:"share"`
	Sample  int64    `json:"sample"`
	Typical *float64 `json:"median"`
	Upper   *float64 `json:"upper"`
}

func (h Handlers) readShareBaseline(ctx context.Context, pubkey, id, selected string, retained int64, now time.Time, items json.RawMessage) *shareBaseline {
	var shares []struct {
		ID      string `json:"id"`
		At      int64  `json:"created_at"`
		Full    bool   `json:"full_window"`
		Overlap bool   `json:"overlap"`
	}
	if json.Unmarshal(items, &shares) != nil {
		return nil
	}
	for _, share := range shares {
		if share.ID != selected || !share.Full || share.Overlap || share.At+86400 > now.Add(-20*time.Minute).Unix() {
			continue
		}
		verified, _ := h.analyticsVerifiedWindows(ctx, retained)
		result := shareBaseline{Share: selected}
		if err := h.pool.QueryRow(ctx, creatorShareBaselineSQL, pubkey, id, share.At, retained, verified).Scan(&result.Sample, &result.Typical, &result.Upper); err != nil {
			slog.WarnContext(ctx, "creator share comparison failed", "error", err)
			return nil
		}
		return &result
	}
	return nil
}

// Focal and comparison works use the same event families, exact boundaries
// and direct-reply rules. Comparison windows with a public share are excluded.
const shareWorkInteractions = `
  SELECT DISTINCT r.source_event_id AS id,r.source_created_at AS at
  FROM reply_count_contributions r
  JOIN thread_edges edge ON edge.child_event_id=r.source_event_id AND edge.parent_event_id=work.id
  JOIN events note ON note.id=r.source_event_id AND note.kind=1 AND NOT note.compact_reply
  WHERE r.target_event_id=work.id AND r.source_pubkey<>$1 AND r.source_created_at>=work.from_at AND r.source_created_at<work.to_at
  UNION ALL
  SELECT r.event_id,r.created_at FROM reaction_events r
  WHERE r.target_event_id=work.id AND r.reactor_pubkey<>$1 AND r.created_at>=work.from_at AND r.created_at<work.to_at
  UNION ALL
  SELECT r.event_id,r.created_at FROM repost_events r
  WHERE r.target_event_id=work.id AND r.reposter_pubkey<>$1 AND r.created_at>=work.from_at AND r.created_at<work.to_at
    AND NULLIF(BTRIM(COALESCE(r.quote,'')), '') IS NULL
`

const creatorShareBaselineSQL = `
WITH subject AS MATERIALIZED (
  SELECT e.id,e.kind,e.created_at,$3::bigint-e.created_at AS age,
    greatest(e.created_at,$3::bigint-86400) AS from_at,$3::bigint+86400 AS to_at,
    CASE WHEN e.kind=30023 THEN 'article' ELSE ` + creatorPostFormat + ` END AS format
  FROM events e LEFT JOIN note_discovery_stats nd ON nd.event_id=e.id
  WHERE e.id=$2 AND e.pubkey=$1 AND e.created_at<=$3::bigint AND NOT e.compact_reply
    AND (e.kind=30023 OR (e.kind=1 AND nd.event_id IS NOT NULL))
    AND greatest(e.created_at,$3::bigint-86400)>=$4::bigint
    AND $5::int8multirange @> int8range(greatest(e.created_at,$3::bigint-86400),$3::bigint+86400,'[)')
), focal AS (
  SELECT work.*, t.before_count AS pace
  FROM subject work
  CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE at<$3::bigint) AS before_count
    FROM (` + shareWorkInteractions + `) observed
  ) t
), peers AS MATERIALIZED (
  SELECT e.id,anchor.at,
    greatest(e.created_at,anchor.at-86400) AS from_at,anchor.at+86400 AS to_at,
    f.pace
  FROM focal f
  JOIN events e ON e.pubkey=$1 AND e.kind=f.kind AND e.created_at<f.created_at AND e.id<>f.id
  LEFT JOIN note_discovery_stats nd ON nd.event_id=e.id
  CROSS JOIN LATERAL (SELECT e.created_at+f.age AS at) anchor
  WHERE e.created_at>=$4::bigint AND NOT e.compact_reply
    AND (e.kind=30023 OR (nd.event_id IS NOT NULL AND ` + creatorPostFormat + `=f.format))
    AND NOT EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=e.id)
    AND $5::int8multirange @> int8range(greatest(e.created_at,anchor.at-86400),anchor.at+86400,'[)')
    AND NOT EXISTS (
      SELECT 1 FROM repost_events r
      WHERE r.target_event_id=e.id AND r.reposter_pubkey<>$1
        AND r.created_at>=greatest(e.created_at,anchor.at-86400) AND r.created_at<anchor.at+86400
    )
    AND NOT EXISTS (
      SELECT 1 FROM quote_contributions q JOIN events quote ON quote.id=q.source_event_id
      WHERE q.target_event_id=e.id AND quote.pubkey<>$1
        AND quote.created_at>=greatest(e.created_at,anchor.at-86400) AND quote.created_at<anchor.at+86400
    )
  ORDER BY e.created_at DESC,e.id LIMIT 60
), measured AS (
  SELECT work.pace,t.peer_pace,t.after
  FROM peers work
  CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE at<work.at) AS peer_pace,count(*) FILTER (WHERE at>work.at) AS after
    FROM (` + shareWorkInteractions + `) observed
  ) t
)
SELECT count(*) AS sample,
  CASE WHEN count(*)>=10 THEN percentile_cont(.5) WITHIN GROUP (ORDER BY after) END AS median,
  CASE WHEN count(*)>=10 THEN percentile_cont(.75) WITHIN GROUP (ORDER BY after) END AS upper_quartile
FROM measured
WHERE abs(pace-peer_pace)<=greatest(1,pace/4)
`
