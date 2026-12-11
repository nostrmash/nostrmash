package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

const resurfacedWorksScanned = 200
const resurfacedItemLimit = 6

type resurfacedEvent struct {
	ID      string `json:"id"`
	At      int64  `json:"at"`
	Reply   bool   `json:"reply"`
	Quote   bool   `json:"quote"`
	Excerpt string `json:"excerpt"`
}

type resurfacedWork struct {
	ID      string            `json:"id"`
	Kind    int               `json:"kind"`
	At      int64             `json:"at"`
	Excerpt string            `json:"excerpt"`
	Replies int64             `json:"replies"`
	Quotes  int64             `json:"quotes"`
	Events  int64             `json:"events"`
	Actors  int64             `json:"accounts"`
	Samples []resurfacedEvent `json:"samples"`
}

type creatorResurfaced struct {
	Pubkey     string           `json:"pubkey"`
	Start      int64            `json:"start"`
	End        int64            `json:"end"`
	CapturedAt time.Time        `json:"captured_at"`
	Status     string           `json:"status"`
	Scanned    int              `json:"scanned"`
	Truncated  bool             `json:"truncated"`
	Works      []resurfacedWork `json:"works"`
}

func (h Handlers) GetCreatorResurfaced(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("pubkey")
	query := r.URL.Query()
	start, startErr := strconv.ParseInt(query.Get("start"), 10, 64)
	end, endErr := strconv.ParseInt(query.Get("end"), 10, 64)
	now := time.Now().UTC().Truncate(time.Second)
	if !creatorKey(key) || startErr != nil || endErr != nil ||
		start < now.Unix()-33*86400 || end <= start || end > now.Unix() || end-start > 31*86400 {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hex pubkey and a completed interval of at most 30 local days in Unix seconds")
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "resurfaced conversations are unavailable")
		return
	}
	retainedSince, _, err := creatorMeasurementWindow(now)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "engagement retention invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	out, err := h.readCreatorResurfaced(ctx, key, start, end, retainedSince, now)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "resurfaced conversations could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, out)
}

func (h Handlers) readCreatorResurfaced(ctx context.Context, key string, start, end, retainedSince int64, now time.Time) (creatorResurfaced, error) {
	out := creatorResurfaced{Pubkey: key, Start: start, End: end, CapturedAt: now, Status: "unavailable", Works: []resurfacedWork{}}
	if start < retainedSince {
		return out, nil
	}
	var work []byte
	if err := h.pool.QueryRow(ctx, creatorResurfacedSQL, key, start, end, resurfacedWorksScanned, resurfacedItemLimit).Scan(&out.Scanned, &out.Truncated, &work); err != nil {
		return out, err
	}
	if err := json.Unmarshal(work, &out.Works); err != nil {
		return out, err
	}
	out.Status = "observed"
	return out, nil
}

const creatorResurfacedSQL = `
	WITH catalog AS MATERIALIZED (
		SELECT e.id,e.kind,e.created_at
		FROM events e
		WHERE e.pubkey=$1 AND e.kind IN (1,30023) AND e.created_at >= $2::bigint-90*86400 AND e.created_at < $2
		  AND NOT e.compact_reply AND NOT EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=e.id)
		ORDER BY e.created_at DESC,e.id LIMIT ($4::int+1)
	), works AS MATERIALIZED (
		SELECT c.*, r.kind::text || ':' || lower(r.pubkey) || ':' || r.d_tag AS address
		FROM catalog c LEFT JOIN replaceable_state r ON c.kind=30023 AND r.event_id=c.id AND r.pubkey=$1 AND r.kind=30023
		ORDER BY c.created_at DESC,c.id LIMIT $4
	), refs AS (
		SELECT w.id AS target, c.source_event_id AS source, true AS reply, false AS quote
		FROM reply_count_contributions c
		JOIN works w ON w.id=c.target_event_id
		JOIN thread_edges edge ON edge.child_event_id=c.source_event_id AND edge.parent_event_id=w.id
		WHERE c.target_pubkey=$1 AND c.source_pubkey<>$1 AND c.source_created_at >= $2 AND c.source_created_at < $3
		UNION ALL
		SELECT w.id, q.source_event_id, false, true
		FROM works w JOIN quote_contributions q ON q.target_event_id=w.id AND q.target_event_id<>''
		JOIN events e ON e.id=q.source_event_id AND e.created_at >= $2 AND e.created_at < $3
		UNION ALL
		SELECT w.id,q.source_event_id,false,true
		FROM works w JOIN quote_contributions q ON q.target_address=w.address AND q.target_address<>''
		JOIN events e ON e.id=q.source_event_id AND e.created_at >= $2 AND e.created_at < $3
	), distinct_refs AS MATERIALIZED (
		SELECT r.target,r.source,e.pubkey,e.created_at,bool_or(r.reply) AS reply,bool_or(r.quote) AS quote
		FROM refs r JOIN events e ON e.id=r.source AND e.kind=1 AND e.pubkey<>$1 AND NOT e.compact_reply
		WHERE e.created_at >= $2 AND e.created_at < $3
		GROUP BY r.target,r.source,e.pubkey,e.created_at
	), ranked AS (
		SELECT target, count(*)::bigint AS events,
		       count(*) FILTER (WHERE reply) AS replies, count(*) FILTER (WHERE quote) AS quotes,
		       count(DISTINCT pubkey) AS accounts, max(created_at) AS latest
		FROM distinct_refs GROUP BY target
		ORDER BY (bool_or(reply) AND bool_or(quote)) DESC, accounts DESC, latest DESC, target
		LIMIT $5
	), summaries AS (
		SELECT w.id,w.kind,w.created_at AS at,left(e.content,220) AS excerpt,r.replies,r.quotes,r.events,r.accounts,r.latest,
		       (SELECT coalesce(jsonb_agg(jsonb_build_object('id',s.source,'at',s.created_at,'reply',s.reply,'quote',s.quote,
			     'excerpt',left(src.content,220)) ORDER BY s.created_at DESC,s.source),'[]'::jsonb)
		        FROM (
			  (SELECT * FROM distinct_refs d WHERE d.target=w.id AND d.reply ORDER BY created_at DESC,source LIMIT 3)
			  UNION
			  (SELECT * FROM distinct_refs d WHERE d.target=w.id AND d.quote ORDER BY created_at DESC,source LIMIT 3)
		        ) s JOIN events src ON src.id=s.source) AS samples
		FROM ranked r JOIN works w ON w.id=r.target JOIN events e ON e.id=w.id
	)
	SELECT (SELECT count(*) FROM works), (SELECT count(*) FROM catalog)>$4,
	       coalesce(jsonb_agg(to_jsonb(s)-'latest' ORDER BY (s.replies>0 AND s.quotes>0) DESC,s.accounts DESC,s.latest DESC,s.id),'[]'::jsonb)
	FROM summaries s
`
