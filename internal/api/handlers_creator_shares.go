package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

func (h Handlers) GetCreatorShares(w http.ResponseWriter, r *http.Request) {
	pubkey, id := r.PathValue("pubkey"), r.PathValue("id")
	q := r.URL.Query()
	start, startErr := strconv.ParseInt(q.Get("start"), 10, 64)
	end, endErr := strconv.ParseInt(q.Get("end"), 10, 64)
	now := time.Now().UTC().Truncate(time.Second)
	if !creatorKey(pubkey) || !creatorKey(id) || startErr != nil || endErr != nil ||
		start < now.Unix()-33*86400 || end <= start || end > now.Unix() || end-start > 8*86400 {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected an authored event and up to eight recent days")
		return
	}
	retained, _, err := creatorMeasurementWindow(now)
	if h.pool == nil || err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "share evidence is unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	var owned, limited bool
	var items json.RawMessage
	err = h.pool.QueryRow(ctx, creatorSharesSQL, pubkey, id, start, end, retained, now.Unix()).Scan(&owned, &limited, &items)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "share evidence could not be read")
		return
	}
	if !owned {
		writeError(ctx, w, http.StatusNotFound, "not_found", "authored event is unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"pubkey": pubkey, "id": id, "start": start, "end": end,
		"outside_retention": start < retained, "limited": limited,
		"measured_at": now, "items": items,
	})
}

// Use exact signed references for responses to a share. Separate later observed
// events on the original and follower gains from that direct evidence.
const creatorSharesSQL = `
WITH owned AS (
  SELECT id FROM events WHERE id=$2 AND pubkey=$1 AND kind IN (1,30023)
), sharing AS MATERIALIZED (
  SELECT DISTINCT e.id,e.pubkey,e.created_at,
    CASE WHEN NULLIF(BTRIM(COALESCE(r.quote,'')), '') IS NULL THEN 'repost' ELSE 'quote' END AS kind
  FROM owned o JOIN repost_events r ON r.target_event_id=o.id
  JOIN events e ON e.id=r.event_id AND e.pubkey<>$1
  WHERE r.created_at>=greatest($3::bigint-86400,$5::bigint) AND r.created_at<least($4::bigint+86400,$6::bigint)
  UNION
  SELECT DISTINCT e.id,e.pubkey,e.created_at,'quote'
  FROM owned o JOIN quote_contributions q ON q.target_event_id=o.id
  JOIN events e ON e.id=q.source_event_id AND e.pubkey<>$1 AND e.kind=1 AND NOT e.compact_reply
  WHERE e.created_at>=greatest($3::bigint-86400,$5::bigint) AND e.created_at<least($4::bigint+86400,$6::bigint)
), picked AS (
  SELECT s.*,
    EXISTS (SELECT 1 FROM sharing other WHERE other.id<>s.id
      AND other.created_at > s.created_at-86400 AND other.created_at < s.created_at+86400) AS overlap,
    s.created_at+86400 <= $6 AND s.created_at-86400 >= $5 AS full_window
  FROM sharing s WHERE s.created_at >= $3 AND s.created_at < $4
  ORDER BY s.created_at DESC,s.id LIMIT 21
), response AS (
  SELECT s.*,branch.replies,branch.reactions,branch.reposts,branch.zaps,
    original.interactions,original.accounts,gains.followers
  FROM (SELECT * FROM picked ORDER BY created_at DESC,id LIMIT 20) s
  CROSS JOIN LATERAL (
    SELECT
      (SELECT count(DISTINCT r.source_event_id) FROM reply_count_contributions r
        JOIN thread_edges e ON e.child_event_id=r.source_event_id AND e.parent_event_id=s.id
        JOIN events note ON note.id=r.source_event_id AND note.kind=1 AND NOT note.compact_reply
        WHERE r.target_event_id=s.id AND r.source_pubkey<>s.pubkey
          AND r.source_created_at>=s.created_at AND r.source_created_at<s.created_at+86400) AS replies,
      (SELECT count(*) FROM reaction_events r WHERE r.target_event_id=s.id AND r.reactor_pubkey<>s.pubkey
        AND r.created_at>=s.created_at AND r.created_at<s.created_at+86400) AS reactions,
      (SELECT count(*) FROM repost_events r WHERE r.target_event_id=s.id AND r.reposter_pubkey<>s.pubkey
        AND r.created_at>=s.created_at AND r.created_at<s.created_at+86400) AS reposts,
      (SELECT count(DISTINCT z.zap_receipt_id) FROM zap_receipts z
        JOIN events e ON e.id=z.zap_receipt_id AND e.kind=9735
        WHERE z.event_id=s.id AND z.receiver_pubkey=s.pubkey AND z.amount_sats>0
          AND z.created_at>=s.created_at AND z.created_at<s.created_at+86400) AS zaps
  ) branch
  LEFT JOIN LATERAL (
    SELECT count(*) AS interactions,count(DISTINCT actor) AS accounts
    FROM (
      SELECT DISTINCT r.source_event_id,r.source_pubkey AS actor FROM reply_count_contributions r
      JOIN events note ON note.id=r.source_event_id AND note.kind=1 AND NOT note.compact_reply
      JOIN thread_edges e ON e.child_event_id=r.source_event_id AND e.parent_event_id=$2
      WHERE r.target_event_id=$2 AND r.source_pubkey<>$1 AND r.source_created_at>s.created_at
        AND r.source_created_at<s.created_at+86400
      UNION ALL
      SELECT r.event_id,r.reactor_pubkey FROM reaction_events r
      WHERE r.target_event_id=$2 AND r.reactor_pubkey<>$1 AND r.created_at>s.created_at
        AND r.created_at<s.created_at+86400
      UNION ALL
      SELECT r.event_id,r.reposter_pubkey FROM repost_events r
      WHERE r.target_event_id=$2 AND r.reposter_pubkey<>$1 AND r.created_at>s.created_at
        AND r.created_at<s.created_at+86400 AND NULLIF(BTRIM(COALESCE(r.quote,'')), '') IS NULL
    ) subsequent
    WHERE NOT s.overlap AND s.full_window
  ) original ON NOT s.overlap AND s.full_window
  LEFT JOIN LATERAL (
    SELECT count(DISTINCT follower_pubkey) AS followers FROM follower_gain_events g
    WHERE NOT s.overlap AND s.full_window AND g.followed_pubkey=$1
      AND g.gained_at>s.created_at AND g.gained_at<s.created_at+86400
  ) gains ON NOT s.overlap AND s.full_window
)
SELECT EXISTS(SELECT 1 FROM owned),(SELECT count(*)>20 FROM picked),
  (SELECT coalesce(jsonb_agg(to_jsonb(response) ORDER BY created_at DESC,id),'[]'::jsonb) FROM response)
`
