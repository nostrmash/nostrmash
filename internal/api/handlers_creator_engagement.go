package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

const engagementContentLimit = 8

var errEngagementInterval = errors.New("expected up to 30 completed local days as ascending Unix-second boundaries and a selected day start")

type creatorEngagementDay struct {
	Start   int64  `json:"start"`
	End     int64  `json:"end"`
	Status  string `json:"status"`
	Count   *int64 `json:"count"`
	Targets int64  `json:"targets"`
}

type creatorEngagementWork struct {
	ID      string `json:"id"`
	Kind    int    `json:"kind"`
	At      int64  `json:"at"`
	Excerpt string `json:"excerpt"`
	Count   int64  `json:"count"`
}

type creatorEngagement struct {
	Pubkey     string                  `json:"pubkey"`
	Metric     string                  `json:"metric"`
	CapturedAt time.Time               `json:"captured_at"`
	Selected   int64                   `json:"selected"`
	Days       []creatorEngagementDay  `json:"days"`
	Works      []creatorEngagementWork `json:"works"`
}

func parseCreatorEngagementBounds(raw []string, selected string, now time.Time) ([]int64, int64, error) {
	if len(raw) < 2 || len(raw) > 31 {
		return nil, 0, errEngagementInterval
	}
	bounds := make([]int64, len(raw))
	for i, value := range raw {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed < now.Unix()-33*86400 || parsed > now.Unix() {
			return nil, 0, errEngagementInterval
		}
		if i > 0 && (parsed-bounds[i-1] < 20*3600 || parsed-bounds[i-1] > 28*3600) {
			return nil, 0, errEngagementInterval
		}
		bounds[i] = parsed
	}
	day, err := strconv.ParseInt(selected, 10, 64)
	if err != nil || !slices.Contains(bounds[:len(bounds)-1], day) {
		return nil, 0, errEngagementInterval
	}
	return bounds, day, nil
}

func (h Handlers) GetCreatorEngagement(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	pubkey, metric := r.PathValue("pubkey"), query.Get("metric")
	source, pendingTypes := creatorEngagementSource(metric)
	if !creatorKey(pubkey) || source == "" {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hex pubkey and replies, reactions, reposts, zaps or sats")
		return
	}
	now := time.Now().UTC().Truncate(time.Second)
	bounds, selected, err := parseCreatorEngagementBounds(query["boundary"], query.Get("day"), now)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "calendar engagement is unavailable")
		return
	}
	retainedSince, coveredSince, err := creatorMeasurementWindow(now)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "engagement retention invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	windows, _ := h.analyticsVerifiedWindows(ctx, retainedSince)
	out, err := h.readCreatorEngagement(ctx, pubkey, metric, source, pendingTypes, bounds, selected, now, retainedSince, coveredSince, windows)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "calendar engagement could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, out)
}

func (h Handlers) readCreatorEngagement(ctx context.Context, pubkey, metric, source string, pendingTypes []string, bounds []int64, selected int64, now time.Time, retainedSince, coveredSince int64, windows ...string) (creatorEngagement, error) {
	out := creatorEngagement{Pubkey: pubkey, Metric: metric, Selected: selected, CapturedAt: now, Works: []creatorEngagementWork{}}
	// Both parts read the same snapshot. The work list is bounded independently
	// of the full counters, so a busy day still has an accurate headline.
	rows, err := h.pool.Query(ctx, creatorEngagementCalendar+source+creatorEngagementGroup,
		pubkey, bounds, retainedSince, coveredSince, selected, now.Add(-20*time.Minute).Unix(), pendingTypes, engagementContentLimit, verifiedRanges(windows))
	if err != nil {
		return out, err
	}
	out.Days, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (day creatorEngagementDay, err error) {
		var works []byte
		if err = row.Scan(&day.Start, &day.End, &day.Status, &day.Count, &day.Targets, &works); err == nil && day.Start == selected {
			err = json.Unmarshal(works, &out.Works)
		}
		return day, err
	})
	return out, err
}

func creatorEngagementSource(metric string) (string, []string) {
	common := []string{"derive_event_bundle", "rebuild_projection_scope"}
	switch metric {
	case "replies":
		return `SELECT parent.id, c.source_created_at AS at, 1::bigint AS value
			FROM reply_count_contributions c
			JOIN events reply ON reply.id=c.source_event_id
			JOIN events parent ON parent.id=c.target_event_id AND parent.pubkey=$1
			JOIN thread_edges edge ON edge.child_event_id=reply.id AND edge.parent_event_id=parent.id
			WHERE c.target_pubkey=$1 AND c.source_pubkey<>$1 AND parent.kind IN (1,30023)
			  AND NOT reply.compact_reply AND c.source_created_at >= (SELECT first_at FROM scope)
			  AND c.source_created_at < (SELECT last_at FROM scope)`,
			append(common, "derive_event_relationships", "project_reply_counts", "update_thread_projection", "repair_unresolved_references")
	case "reactions":
		return `SELECT target.id, r.created_at AS at, 1::bigint AS value
			FROM reaction_events r JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1
			WHERE r.target_pubkey=$1 AND target.kind IN (1,30023)
			  AND r.created_at >= (SELECT first_at FROM scope) AND r.created_at < (SELECT last_at FROM scope)`,
			append(common, "project_reaction_events")
	case "reposts":
		return `SELECT target.id, r.created_at AS at, 1::bigint AS value
			FROM repost_events r JOIN events target ON target.id=r.target_event_id AND target.pubkey=$1
			WHERE r.target_pubkey=$1 AND target.kind IN (1,30023)
			  AND r.created_at >= (SELECT first_at FROM scope) AND r.created_at < (SELECT last_at FROM scope)`,
			append(common, "project_repost_events")
	case "zaps", "sats":
		value := "1::bigint"
		if metric == "sats" {
			value = "z.amount_sats"
		}
		return `SELECT target.id, z.created_at AS at, ` + value + ` AS value
			FROM zap_receipts z
			JOIN events receipt ON receipt.id=z.zap_receipt_id AND receipt.kind=9735
			JOIN events target ON target.id=z.event_id AND target.pubkey=$1
			WHERE z.receiver_pubkey=$1 AND target.kind IN (1,30023) AND z.amount_sats>0
			  AND z.created_at >= (SELECT first_at FROM scope) AND z.created_at < (SELECT last_at FROM scope)`,
			append(common, "project_zap_receipts")
	default:
		return "", nil
	}
}

const creatorEngagementCalendar = `
	WITH windows AS (
		SELECT at AS start_at, lead(at) OVER (ORDER BY day) AS end_at, day
		FROM unnest($2::bigint[]) WITH ORDINALITY AS b(at,day)
	), scope AS (
		SELECT min(start_at) FILTER (WHERE start_at >= $3::bigint) AS first_at, max(end_at) AS last_at
		FROM windows WHERE end_at IS NOT NULL
	), contributions AS (
`

const creatorEngagementGroup = `
	), by_work AS MATERIALIZED (
		SELECT width_bucket(at,$2::bigint[]) AS day,id,sum(value)::bigint AS value
		FROM contributions GROUP BY 1,2
	), totals AS (
		SELECT day, sum(value)::bigint AS value, count(*)::bigint AS targets
		FROM by_work GROUP BY day
	), selected_works AS (
		SELECT b.id,b.value
		FROM by_work b JOIN windows w USING(day)
		WHERE w.start_at=$5::bigint
		ORDER BY b.value DESC,b.id LIMIT $8
	), evidence AS (
		SELECT coalesce(jsonb_agg(jsonb_build_object('id',e.id,'kind',e.kind,'at',e.created_at,
			'excerpt',left(e.content,220),'count',s.value) ORDER BY s.value DESC,e.id),'[]'::jsonb) AS works
		FROM selected_works s JOIN events e ON e.id=s.id
	), assessed AS (
		SELECT w.start_at,w.end_at,coalesce(t.value,0) AS value,coalesce(t.targets,0) AS targets,
		       CASE
			 WHEN w.start_at < $3 THEN 'unavailable'
			 WHEN (($4::bigint > 0 AND w.start_at >= $4) OR $9::int8multirange @> int8range(w.start_at,w.end_at,'[)')) AND w.end_at <= $6::bigint
			   AND NOT EXISTS (SELECT 1 FROM jobs WHERE status IN ('pending','running','dead')
			     AND created_at >= to_timestamp(w.start_at) AND created_at < to_timestamp(w.end_at)
			     AND job_type=ANY($7::text[])) THEN 'covered'
			 WHEN t.value > 0 THEN 'observed'
			 ELSE 'pending' END AS status
		FROM windows w LEFT JOIN totals t USING(day) WHERE w.end_at IS NOT NULL
	)
	SELECT start_at,end_at,status,CASE WHEN status IN ('covered','observed') THEN value END,targets,
	       CASE WHEN start_at=$5 THEN works ELSE '[]'::jsonb END
	FROM assessed CROSS JOIN evidence ORDER BY start_at
`
