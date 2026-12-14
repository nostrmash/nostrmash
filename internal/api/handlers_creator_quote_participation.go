package api

import (
	"context"
	"net/http"
	"time"
)

type quoteParticipation struct {
	Pubkey   string `json:"pubkey"`
	Original string `json:"original"`
	Quote    string `json:"quote"`
	Status   string `json:"status"`
	Eligible *int   `json:"eligible"`
	Engaged  *int   `json:"engaged_again"`
}

func (h Handlers) GetCreatorQuoteParticipation(w http.ResponseWriter, r *http.Request) {
	pubkey, original, quote := r.PathValue("pubkey"), r.PathValue("id"), r.PathValue("quote")
	if !creatorKey(pubkey) || !creatorKey(original) || !creatorKey(quote) || original == quote {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected the creator, original and public quote IDs")
		return
	}
	now := time.Now().UTC()
	retained, _, err := creatorMeasurementWindow(now)
	if h.pool == nil || err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "quote participation is unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	verified, _ := h.analyticsVerifiedWindows(ctx, retained)
	out := quoteParticipation{Pubkey: pubkey, Original: original, Quote: quote}
	err = h.pool.QueryRow(ctx, creatorQuoteParticipationSQL, pubkey, original, quote, retained, verified, now.Add(-20*time.Minute).Unix()).
		Scan(&out.Status, &out.Eligible, &out.Engaged)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "quote participation could not be read")
		return
	}
	if out.Status == "not_found" {
		writeError(ctx, w, http.StatusNotFound, "not_found", "public quote does not match the authored work")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, out)
}

// First-day quote repliers each get a full seven-day window from their first
// direct reply. The whole eight-day envelope must have verified coverage.
// Return aggregate counts only, and withhold small cells and their complements.
const creatorQuoteParticipationSQL = `
WITH quote AS MATERIALIZED (
  SELECT e.id,e.pubkey,e.created_at AS first_at,e.created_at+86400 AS intake_end,e.created_at+8*86400 AS last_at
  FROM events e JOIN events original ON original.id=$2 AND original.pubkey=$1 AND original.kind IN (1,30023)
  WHERE e.id=$3 AND e.pubkey<>$1 AND e.created_at>=original.created_at
    AND e.kind IN (1,6,16) AND NOT e.compact_reply
    AND (EXISTS (SELECT 1 FROM quote_contributions q WHERE q.source_event_id=e.id AND q.target_event_id=original.id)
      OR EXISTS (SELECT 1 FROM repost_events r WHERE r.event_id=e.id AND r.target_event_id=original.id
        AND NULLIF(BTRIM(COALESCE(r.quote,'')), '') IS NOT NULL))
), scope AS MATERIALIZED (
  SELECT q.*,CASE WHEN q.first_at<$4::bigint THEN 'expired'
    WHEN q.last_at>$6::bigint THEN 'pending'
    WHEN NOT ($5::int8multirange @> int8range(q.first_at,q.last_at,'[)')) OR EXISTS (
      SELECT 1 FROM jobs WHERE status IN ('pending','running','dead') AND created_at>=to_timestamp(q.first_at)
        AND created_at<to_timestamp(q.last_at) AND job_type IN ('derive_event_bundle','rebuild_projection_scope',
          'derive_event_relationships','update_thread_projection','repair_unresolved_references',
          'project_reply_counts','project_reaction_events','project_repost_events')
    ) THEN 'unconfirmed' ELSE 'covered' END AS status
  FROM quote q
), replies AS MATERIALIZED (
  SELECT r.source_pubkey AS actor,r.source_created_at AS at
  FROM (SELECT * FROM scope WHERE status='covered') s
  JOIN reply_count_contributions r ON r.target_event_id=s.id AND r.source_created_at>=s.first_at
    AND r.source_created_at<s.intake_end AND r.source_pubkey NOT IN ($1,s.pubkey)
  JOIN events note ON note.id=r.source_event_id AND note.kind=1 AND NOT note.compact_reply
  WHERE EXISTS (SELECT 1 FROM thread_edges edge WHERE edge.child_event_id=r.source_event_id AND edge.parent_event_id=s.id)
  LIMIT 3001
), participants AS MATERIALIZED (
  SELECT actor,min(at) AS at FROM replies GROUP BY actor LIMIT 257
), counts AS (
  SELECT (SELECT count(*) FROM replies) AS replies,(SELECT count(*) FROM participants) AS eligible
), outcomes AS (
  SELECT count(*) AS engaged FROM (SELECT * FROM participants WHERE EXISTS (
    SELECT 1 FROM counts WHERE replies<=3000 AND eligible BETWEEN 5 AND 256
  )) p
  WHERE EXISTS (
    SELECT 1 FROM reply_count_contributions r
    JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1 AND target.kind IN (1,30023)
    JOIN events note ON note.id=r.source_event_id AND note.kind=1 AND NOT note.compact_reply
    WHERE r.source_pubkey=p.actor AND r.target_event_id<>$2 AND r.source_created_at>p.at AND r.source_created_at<p.at+7*86400
      AND EXISTS (SELECT 1 FROM thread_edges edge WHERE edge.child_event_id=r.source_event_id AND edge.parent_event_id=target.id)
    UNION ALL
    SELECT 1 FROM reaction_events r JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1 AND target.kind IN (1,30023)
    WHERE r.reactor_pubkey=p.actor AND r.target_event_id<>$2 AND r.created_at>p.at AND r.created_at<p.at+7*86400
    UNION ALL
    SELECT 1 FROM repost_events r JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1 AND target.kind IN (1,30023)
    WHERE r.reposter_pubkey=p.actor AND r.target_event_id<>$2 AND r.created_at>p.at AND r.created_at<p.at+7*86400
  )
), result AS (
  SELECT CASE WHEN s.status IS NULL THEN 'not_found' WHEN s.status<>'covered' THEN s.status
    WHEN c.replies>3000 OR c.eligible>256 THEN 'limited' WHEN c.eligible BETWEEN 1 AND 4 THEN 'suppressed'
    WHEN o.engaged BETWEEN 1 AND 4 OR c.eligible-o.engaged BETWEEN 1 AND 4 THEN 'split_withheld'
    ELSE 'covered' END AS status,c.eligible,o.engaged
  FROM counts c CROSS JOIN outcomes o LEFT JOIN scope s ON true
)
SELECT status,CASE WHEN status IN ('covered','split_withheld') THEN eligible END AS eligible,
  CASE WHEN status='covered' THEN engaged END AS engaged FROM result
`
