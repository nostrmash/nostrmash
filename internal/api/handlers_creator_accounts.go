package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

func (h Handlers) CreatorAccountsHandler() http.Handler {
	if h.creatorAnalyticsToken == "" {
		return http.NotFoundHandler()
	}
	return RequireBearerToken(h.creatorAnalyticsToken, http.HandlerFunc(h.getCreatorAccounts))
}

func (h Handlers) getCreatorAccounts(w http.ResponseWriter, r *http.Request) {
	pubkey := r.PathValue("pubkey")
	raw := r.URL.Query()["boundary"]
	now := time.Now().UTC().Truncate(time.Second)
	if !creatorKey(pubkey) || len(raw) != 8 {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a creator and seven completed days")
		return
	}
	bounds, _, err := parseCreatorEngagementBounds(raw, raw[0], now)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a creator and seven completed days")
		return
	}
	retained, _, err := creatorMeasurementWindow(now)
	if h.pool == nil || err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "account rankings are unavailable")
		return
	}
	if bounds[0] < retained {
		writeError(r.Context(), w, http.StatusGone, "outside_retention", "the complete period is outside retention")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	var rows json.RawMessage
	var total, regular int64
	if err := h.pool.QueryRow(ctx, creatorAccountsSQL, pubkey, bounds).Scan(&total, &regular, &rows); err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "account rankings could not be read")
		return
	}
	var repeatCount *int64
	if regular >= 5 && total-regular >= 5 {
		repeatCount = &regular
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"pubkey": pubkey, "start": bounds[0], "end": bounds[7], "measured_at": now,
		"accounts": total, "regular": repeatCount, "rows": rows,
	})
}

// Exact signed references enter one interaction family per event. Rank
// the complete observed set before reducing it to ten rows per sort.
const creatorAccountsSQL = `
WITH scope AS (
	SELECT ($2::bigint[])[1] AS start_at,($2::bigint[])[8] AS end_at
), activity AS (
	SELECT 'replies' AS family,r.source_event_id AS event,r.target_event_id AS work,r.source_pubkey AS actor,r.source_created_at AS at
	FROM scope s JOIN reply_count_contributions r ON r.target_pubkey=$1 AND r.source_created_at>=s.start_at AND r.source_created_at<s.end_at
	JOIN events reply ON reply.id=r.source_event_id AND reply.kind=1 AND NOT reply.compact_reply
	JOIN thread_edges edge ON edge.child_event_id=reply.id AND edge.parent_event_id=r.target_event_id
	UNION ALL
	SELECT 'reactions',r.event_id,r.target_event_id,r.reactor_pubkey,r.created_at
	FROM scope s JOIN reaction_events r ON r.target_pubkey=$1 AND r.created_at>=s.start_at AND r.created_at<s.end_at
	UNION ALL
	SELECT CASE WHEN NULLIF(BTRIM(COALESCE(r.quote,'')), '') IS NULL THEN 'reposts' ELSE 'quotes' END,
		r.event_id,r.target_event_id,r.reposter_pubkey,r.created_at
	FROM scope s JOIN repost_events r ON r.target_pubkey=$1 AND r.created_at>=s.start_at AND r.created_at<s.end_at
	UNION ALL
	SELECT 'quotes',quote.id,target.id,quote.pubkey,quote.created_at
	FROM events target JOIN quote_contributions q ON q.target_event_id=target.id AND q.target_event_id<>''
	JOIN events quote ON quote.id=q.source_event_id AND quote.kind=1 AND NOT quote.compact_reply
	CROSS JOIN scope s
	WHERE target.pubkey=$1 AND target.kind IN (1,30023) AND quote.created_at>=s.start_at AND quote.created_at<s.end_at
), valid AS MATERIALIZED (
	SELECT DISTINCT ON (a.event) a.*
	FROM activity a
	JOIN events target ON target.id=a.work AND target.pubkey=$1 AND target.kind IN (1,30023) AND NOT target.compact_reply
	WHERE a.actor<>$1 AND a.actor <> ''
	  AND NOT EXISTS (SELECT 1 FROM mute_edges m WHERE m.muter=$1 AND m.muted=a.actor)
	  AND NOT EXISTS (SELECT 1 FROM deletion_events d WHERE d.target_event_id=a.event AND d.deleter_pubkey=a.actor)
	  AND NOT EXISTS (SELECT 1 FROM deletion_events d WHERE d.target_event_id=a.work AND d.deleter_pubkey=$1)
	ORDER BY a.event,a.family,a.work
), stats AS (
	SELECT actor,count(DISTINCT work) AS works,count(DISTINCT width_bucket(at,$2::bigint[])) AS days,
		max(at) AS latest,count(*) FILTER (WHERE family='replies') AS replies,
		count(*) FILTER (WHERE family='reactions') AS reactions,
		count(*) FILTER (WHERE family='reposts') AS reposts,
		count(*) FILTER (WHERE family='quotes') AS quotes
	FROM valid GROUP BY actor
), ordered AS (
	SELECT s.*,sort.name, row_number() OVER (PARTITION BY sort.name ORDER BY sort.value DESC,
	  CASE WHEN sort.name='regular' THEN s.days ELSE 0 END DESC,s.latest DESC,s.actor) AS position
	FROM stats s
	CROSS JOIN LATERAL (VALUES ('regular',CASE WHEN s.works>=2 AND s.days>=2 THEN s.works ELSE 0 END),
		('replies',s.replies),('reactions',s.reactions),('reposts',s.reposts),('quotes',s.quotes)) sort(name,value)
	WHERE sort.value>0
), selected AS (
	SELECT o.*, recent.event,recent.work,recent.at AS evidence_at
	FROM ordered o
	CROSS JOIN LATERAL (
		SELECT v.event,v.work,v.at FROM valid v WHERE v.actor=o.actor AND (o.name='regular' OR o.name=v.family)
		ORDER BY v.at DESC,v.event LIMIT 1
	) recent
	WHERE o.position<=10
)
SELECT (SELECT count(*) FROM stats),
	(SELECT count(*) FROM stats WHERE works>=2 AND days>=2),
	(SELECT coalesce(jsonb_agg(to_jsonb(selected) ORDER BY name,position),'[]'::jsonb) FROM selected)
`
