package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

const creatorPerformanceDefinition = "creator-performance-v1"
const creatorWorkDayLimit = 256

type creatorPerformance struct {
	Pubkey       string          `json:"pubkey"`
	Definition   string          `json:"definition"`
	MeasuredAt   time.Time       `json:"measured_at"`
	RetainedFrom int64           `json:"retained_from"`
	Relays       []string        `json:"relays"`
	Days         json.RawMessage `json:"days"`
	Leaders      json.RawMessage `json:"leaders"`
	WorkDays     json.RawMessage `json:"work_days,omitempty"`
}

func (h Handlers) GetCreatorPerformance(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	pubkey := r.PathValue("pubkey")
	now := time.Now().UTC().Truncate(time.Second)
	raw := query["boundary"]
	if !creatorKey(pubkey) || len(raw) != 8 {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hex pubkey and eight local-midnight Unix-second boundaries")
		return
	}
	bounds, _, err := parseCreatorEngagementBounds(raw, raw[0], now)
	limit := 3
	if query.Has("limit") {
		limit, _ = strconv.Atoi(query.Get("limit"))
	}
	if err != nil || limit < 1 || limit > 20 {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected seven completed days and a limit between 1 and 20")
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "performance is unavailable")
		return
	}
	retained, _, err := creatorMeasurementWindow(now)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "engagement retention invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	verified, relays := h.analyticsVerifiedWindows(ctx, retained)
	out := creatorPerformance{
		Pubkey: pubkey, Definition: creatorPerformanceDefinition, MeasuredAt: now,
		RetainedFrom: retained, Relays: relays,
	}
	workDayLimit := 0
	if query.Get("work_days") == "true" {
		workDayLimit = creatorWorkDayLimit
	}
	out.Days, out.Leaders, out.WorkDays, err = h.readCreatorPerformance(ctx, pubkey, bounds, retained, verified, now.Add(-20*time.Minute).Unix(), limit, workDayLimit)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "performance could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, out)
}

func (h Handlers) readCreatorPerformance(ctx context.Context, pubkey string, bounds []int64, retained int64, verified string, settled int64, limit, workDayLimit int) (days, leaders, workDays json.RawMessage, err error) {
	err = h.pool.QueryRow(ctx, creatorPerformanceSQL, pubkey, bounds, retained, verified, settled, limit, workDayLimit).Scan(&days, &leaders, &workDays)
	return
}

// Each interaction family has a disjoint source event kind. Group by work
// over the entire interval before applying the response limit.
const creatorPerformanceSQL = `
WITH windows AS (
  SELECT at AS start_at, lead(at) OVER (ORDER BY day) AS end_at, day
  FROM unnest($2::bigint[]) WITH ORDINALITY AS b(at,day)
), scope AS (
  SELECT min(start_at) FILTER (WHERE start_at >= $3::bigint) AS first_at, max(end_at) AS last_at
  FROM windows WHERE end_at IS NOT NULL
), contributions AS (
  SELECT DISTINCT 'replies'::text AS metric, c.source_event_id AS event_id, parent.id, c.source_created_at AS at
  FROM reply_count_contributions c
  JOIN events reply ON reply.id=c.source_event_id
  JOIN events parent ON parent.id=c.target_event_id AND parent.pubkey=$1
  JOIN thread_edges edge ON edge.child_event_id=reply.id AND edge.parent_event_id=parent.id
  WHERE c.target_pubkey=$1 AND c.source_pubkey<>$1 AND parent.kind IN (1,30023)
    AND reply.kind=1 AND NOT reply.compact_reply AND c.source_created_at >= (SELECT first_at FROM scope)
    AND c.source_created_at < (SELECT last_at FROM scope)
  UNION ALL
  SELECT 'reactions', r.event_id, target.id, r.created_at
  FROM reaction_events r JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1
  WHERE r.target_pubkey=$1 AND r.reactor_pubkey<>$1 AND target.kind IN (1,30023)
    AND r.created_at >= (SELECT first_at FROM scope) AND r.created_at < (SELECT last_at FROM scope)
  UNION ALL
  SELECT 'reposts', r.event_id, target.id, r.created_at
  FROM repost_events r JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1
  WHERE r.target_pubkey=$1 AND r.reposter_pubkey<>$1 AND target.kind IN (1,30023)
    AND NULLIF(BTRIM(COALESCE(r.quote,'')), '') IS NULL
    AND r.created_at >= (SELECT first_at FROM scope) AND r.created_at < (SELECT last_at FROM scope)
), daily AS (
  SELECT width_bucket(at,$2::bigint[]) AS day,
    count(*) FILTER (WHERE metric='replies') AS replies,
    count(*) FILTER (WHERE metric='reactions') AS reactions,
    count(*) FILTER (WHERE metric='reposts') AS reposts
  FROM contributions GROUP BY 1
), published AS (
  SELECT width_bucket(e.created_at,$2::bigint[]) AS day, count(*) AS posts
  FROM events e
  WHERE e.pubkey=$1 AND e.kind=1 AND NOT e.compact_reply
    AND e.created_at >= (SELECT first_at FROM scope) AND e.created_at < (SELECT last_at FROM scope)
    AND NOT EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=e.id)
  GROUP BY 1
), measured AS (
  SELECT w.day,w.start_at,w.end_at,d.replies,d.reactions,d.reposts,p.posts,
    w.start_at >= $3::bigint AS retained,
    ($4::int8multirange @> int8range(w.start_at,w.end_at,'[)') AND w.end_at <= $5::bigint
      AND NOT EXISTS (
        SELECT 1 FROM jobs WHERE status IN ('pending','running','dead')
          AND created_at >= to_timestamp(w.start_at) AND created_at < to_timestamp(w.end_at)
          AND job_type IN ('derive_event_bundle','rebuild_projection_scope','derive_event_relationships',
            'project_reply_counts','update_thread_projection','repair_unresolved_references',
            'project_reaction_events','project_repost_events')
      )) AS covered
  FROM windows w LEFT JOIN daily d USING(day) LEFT JOIN published p USING(day)
  WHERE w.end_at IS NOT NULL
), by_work AS (
  SELECT id,count(*) AS interactions,
    count(*) FILTER (WHERE metric='replies') AS replies,
    count(*) FILTER (WHERE metric='reactions') AS reactions,
    count(*) FILTER (WHERE metric='reposts') AS reposts
  FROM contributions GROUP BY id
), ranked AS (
  SELECT b.*, m.metric, m.value,
    rank() OVER (PARTITION BY m.metric ORDER BY m.value DESC) AS rank
  FROM by_work b
  CROSS JOIN LATERAL (VALUES ('interactions',b.interactions),('reactions',b.reactions),
    ('replies',b.replies),('reposts',b.reposts)) AS m(metric,value)
  WHERE m.value>0
), top AS (
  SELECT * FROM (
    SELECT r.*, row_number() OVER (PARTITION BY metric ORDER BY value DESC,id) AS position
    FROM ranked r
  ) s WHERE position<=$6
), daily_work AS (
  SELECT width_bucket(at,$2::bigint[]) AS day,id,
    count(*) FILTER (WHERE metric='replies') AS replies,
    count(*) FILTER (WHERE metric='reactions') AS reactions,
    count(*) FILTER (WHERE metric='reposts') AS reposts
  FROM contributions WHERE $7::int>0 GROUP BY 1,2
), work_days AS (
  SELECT d.day,count(*) AS targets,
    jsonb_agg(jsonb_build_object('id',d.id,'kind',e.kind,'published_at',e.created_at,
      'replies',d.replies,'reactions',d.reactions,'reposts',d.reposts) ORDER BY d.id)
      FILTER (WHERE d.position<=$7::int) AS works
  FROM (SELECT *,row_number() OVER (PARTITION BY day ORDER BY id) AS position FROM daily_work) d
  JOIN events e ON e.id=d.id GROUP BY d.day
)
SELECT (
  SELECT jsonb_agg(jsonb_build_object('start',start_at,'end',end_at,
    'coverage',CASE WHEN NOT retained THEN 'unavailable' WHEN covered THEN 'covered' ELSE 'unconfirmed' END,
    'posts',CASE WHEN covered AND retained THEN coalesce(posts,0) ELSE posts END,
    'replies',CASE WHEN covered AND retained THEN coalesce(replies,0) ELSE nullif(replies,0) END,
    'reactions',CASE WHEN covered AND retained THEN coalesce(reactions,0) ELSE nullif(reactions,0) END,
    'reposts',CASE WHEN covered AND retained THEN coalesce(reposts,0) ELSE nullif(reposts,0) END,
    'interactions',CASE WHEN covered AND retained THEN coalesce(replies,0)+coalesce(reactions,0)+coalesce(reposts,0)
      ELSE nullif(coalesce(replies,0)+coalesce(reactions,0)+coalesce(reposts,0),0) END
  ) ORDER BY start_at) FROM measured
), (
  SELECT coalesce(jsonb_agg(jsonb_build_object('id',t.id,'kind',e.kind,'published_at',e.created_at,
    'metric',t.metric,'rank',t.rank,'value',t.value,'interactions',t.interactions,'replies',t.replies,
    'reactions',t.reactions,'reposts',t.reposts) ORDER BY t.metric,t.position), '[]'::jsonb)
  FROM top t JOIN events e ON e.id=t.id
), CASE WHEN $7::int>0 THEN (
  SELECT jsonb_agg(jsonb_build_object('start',m.start_at,'end',m.end_at,
    'coverage',CASE WHEN NOT m.retained THEN 'unavailable' WHEN w.targets>$7::int THEN 'limited'
      WHEN m.covered THEN 'covered' ELSE 'unconfirmed' END,
    'targets',CASE WHEN m.retained THEN coalesce(w.targets,0) END,
    'works',CASE WHEN m.retained AND coalesce(w.targets,0)<=$7::int THEN coalesce(w.works,'[]'::jsonb) END
  ) ORDER BY m.start_at) FROM measured m LEFT JOIN work_days w USING(day)
) END`
