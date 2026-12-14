package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"
)

type shareFollowSequence struct {
	Share    string `json:"share"`
	Status   string `json:"status"`
	Eligible *int   `json:"eligible"`
	Followed *int   `json:"followed_after"`
}

func (h Handlers) readShareFollowSequence(ctx context.Context, pubkey, selected string, retained int64, now time.Time, items json.RawMessage) *shareFollowSequence {
	var shares []struct {
		ID      string `json:"id"`
		Pubkey  string `json:"pubkey"`
		At      int64  `json:"created_at"`
		Overlap bool   `json:"overlap"`
	}
	if json.Unmarshal(items, &shares) != nil {
		return nil
	}
	for _, share := range shares {
		if share.ID != selected {
			continue
		}
		out := shareFollowSequence{Share: selected}
		switch {
		case share.Overlap:
			out.Status = "overlap"
		case share.At < retained:
			out.Status = "expired"
		case share.At+86400 > now.Add(-20*time.Minute).Unix():
			out.Status = "pending"
		default:
			verified, _ := h.analyticsVerifiedWindows(ctx, retained)
			if err := h.pool.QueryRow(ctx, creatorShareFollowSequenceSQL, pubkey, selected, share.Pubkey, share.At, verified).
				Scan(&out.Status, &out.Eligible, &out.Followed); err != nil {
				slog.WarnContext(ctx, "creator share follow sequence failed", "error", err)
				return nil
			}
		}
		return &out
	}
	return nil
}

// Credit signed contact-list transitions only when a distinct public
// participant still did not follow after their first direct interaction.
// Checks apply to the observed cohort, and no identities leave the source.
const creatorShareFollowSequenceSQL = `
WITH scope AS MATERIALIZED (
  SELECT $4::bigint AS first_at,$4::bigint+86400 AS last_at,
    $5::int8multirange @> int8range($4::bigint,$4::bigint+86400,'[)')
    AND NOT EXISTS (
      SELECT 1 FROM jobs j JOIN events e ON e.id=j.payload->>'event_id'
      WHERE j.status IN ('pending','running','dead') AND e.kind=3
        AND e.created_at>=$4::bigint AND e.created_at<$4::bigint+86400
        AND j.job_type IN ('derive_event_bundle','project_contact_lists_latest','rebuild_projection_scope')
    ) AS covered
), interactions AS MATERIALIZED (
  SELECT actor,at FROM scope s CROSS JOIN LATERAL (
    SELECT r.source_pubkey AS actor,r.source_created_at AS at
    FROM reply_count_contributions r
    JOIN events e ON e.id=r.source_event_id AND e.kind=1 AND NOT e.compact_reply
    WHERE r.target_event_id=$2 AND r.source_created_at>=s.first_at AND r.source_created_at<s.last_at
      AND EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=r.source_event_id AND t.parent_event_id=$2)
    UNION ALL
    SELECT r.reactor_pubkey,r.created_at FROM reaction_events r
    WHERE r.target_event_id=$2 AND r.created_at>=s.first_at AND r.created_at<s.last_at
    UNION ALL
    SELECT r.reposter_pubkey,r.created_at FROM repost_events r
    WHERE r.target_event_id=$2 AND r.created_at>=s.first_at AND r.created_at<s.last_at
    UNION ALL
    SELECT e.pubkey,e.created_at FROM quote_contributions q
    JOIN events e ON e.id=q.source_event_id AND e.kind=1 AND NOT e.compact_reply
    WHERE q.target_event_id=$2 AND e.created_at>=s.first_at AND e.created_at<s.last_at
  ) direct
  WHERE s.covered AND actor NOT IN ($1,$3)
  LIMIT 3001
), participants AS MATERIALIZED (
  SELECT actor,min(at) AS at FROM interactions GROUP BY actor LIMIT 257
), eligible AS (
  SELECT (SELECT count(*) FROM interactions) AS observed,(SELECT count(*) FROM participants) AS people
), confirmed AS (
  SELECT count(*) FILTER (WHERE proven) AS followed,count(*) FILTER (WHERE proven IS NOT TRUE) AS unresolved
  FROM (
    SELECT g.prior_list_created_at>p.at AND g.prior_list_created_at<g.gained_at
      AND g.source_event_id IS NOT NULL AND g.prior_list_event_id IS NOT NULL
      AND NOT relay_intel_deleted(p.actor,3,'',g.source_event_id,g.gained_at)
      AND NOT relay_intel_deleted(p.actor,3,'',g.prior_list_event_id,g.prior_list_created_at) AS proven
    FROM scope s JOIN participants p ON true
    JOIN follower_gain_events g ON g.followed_pubkey=$1 AND g.follower_pubkey=p.actor
      AND g.gained_at>p.at AND g.gained_at<s.last_at
    WHERE EXISTS (SELECT 1 FROM eligible WHERE observed<=3000 AND people BETWEEN 5 AND 256)
  ) transitions
), classified AS (
  SELECT CASE WHEN NOT s.covered THEN 'unconfirmed' WHEN e.observed>3000 OR e.people>256 THEN 'limited'
    WHEN e.people BETWEEN 1 AND 4 THEN 'suppressed'
    WHEN c.unresolved>0 THEN 'ordering_unconfirmed'
    WHEN c.followed BETWEEN 1 AND 4 OR e.people-c.followed BETWEEN 1 AND 4 THEN 'split_withheld'
    ELSE 'covered' END AS status,e.people,c.followed
  FROM scope s CROSS JOIN eligible e CROSS JOIN confirmed c
)
SELECT status,CASE WHEN status IN ('covered','split_withheld') THEN people END AS people,
  CASE WHEN status='covered' THEN followed END AS followed
FROM classified
`
