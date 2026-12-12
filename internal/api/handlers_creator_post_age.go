package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

type postAgePoint struct {
	Hour      int   `json:"hour"`
	Covered   bool  `json:"covered"`
	Replies   int64 `json:"replies"`
	Reactions int64 `json:"reactions"`
	Reposts   int64 `json:"reposts"`
	Zaps      int64 `json:"zaps"`
	Sats      int64 `json:"sats"`
}

type postAgeSeries struct {
	EventID    string         `json:"id"`
	CreatedAt  int64          `json:"created_at"`
	Format     string         `json:"format"`
	CapturedAt *time.Time     `json:"captured_at"`
	Points     []postAgePoint `json:"points"`
}

type postAgeResponse struct {
	Pubkey        string          `json:"pubkey"`
	Captured      int64           `json:"captured"`
	RetainedSince int64           `json:"retained_since"`
	Series        *postAgeSeries  `json:"series,omitempty"`
	Peers         []postAgeSeries `json:"peers"`
}

func (h Handlers) GetCreatorPostAge(w http.ResponseWriter, r *http.Request) {
	pubkey, selected := r.PathValue("pubkey"), r.URL.Query().Get("event")
	kind, validKind := creatorContentKind(r)
	if !validKind || !creatorKey(pubkey) || (selected != "" && !creatorKey(selected)) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected hex public key, optional event ID and a supported content kind")
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "post age measurements unavailable")
		return
	}

	now := time.Now().UTC().Truncate(time.Second)
	retainedSince, coveredSince, err := creatorMeasurementWindow(now)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "engagement retention invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	result, err := h.creatorPostAge(ctx, pubkey, selected, now, retainedSince, coveredSince, kind)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "post age measurements could not be read")
		return
	}
	if selected != "" && result.Series == nil {
		writeError(ctx, w, http.StatusNotFound, "not_found", "content was not found for this author")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, result)
}

func (h Handlers) creatorPostAge(ctx context.Context, pubkey, selected string, now time.Time, retainedSince, coveredSince int64, kind int) (postAgeResponse, error) {
	out := postAgeResponse{
		Pubkey: pubkey, RetainedSince: retainedSince, Peers: []postAgeSeries{},
	}
	result, err := h.pool.Exec(ctx, creatorPostAgeCapture, pubkey, selected, retainedSince, now, coveredSince, kind)
	if err != nil {
		return out, err
	}
	out.Captured = result.RowsAffected()
	if selected == "" {
		return out, nil
	}

	rows, err := h.pool.Query(ctx, creatorPostAgeRead, pubkey, selected, kind)
	if err != nil {
		return out, err
	}
	curves, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (series postAgeSeries, err error) {
		var points []byte
		if err = row.Scan(&series.EventID, &series.CreatedAt, &series.Format, &series.CapturedAt, &points); err == nil {
			err = json.Unmarshal(points, &series.Points)
		}
		return series, err
	})
	if err != nil {
		return out, err
	}
	if len(curves) != 0 {
		out.Series, out.Peers = &curves[0], curves[1:]
	}
	return out, nil
}

// Capture only while the whole interval remains reconstructable. Each indexed
// contribution is read once and assigned to its first exclusive cutoff. The
// window sums then give the cumulative curve without a scan for each hour.
const creatorPostAgeCapture = `
	WITH candidates AS MATERIALIZED (
		SELECT e.id, e.created_at, LEAST(720, (EXTRACT(EPOCH FROM $4::timestamptz)::bigint - 1200 - e.created_at) / 3600) AS age_hours
		FROM events e
		WHERE e.pubkey=$1 AND e.kind=$6 AND ($2='' OR e.id=$2)
		  AND e.created_at >= $3 AND NOT e.compact_reply
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=e.id)
		ORDER BY e.created_at DESC, e.id DESC LIMIT 100
	), eligible AS (
		SELECT id, created_at, CASE WHEN age_hours <= 48 THEN age_hours ELSE age_hours / 24 * 24 END AS last_hour
		FROM candidates WHERE age_hours >= 1
	), due AS MATERIALIZED (
		SELECT e.*, e.created_at + e.last_hour * 3600 AS cutoff
		FROM eligible e LEFT JOIN creator_post_age_series s ON s.event_id=e.id
		WHERE s.event_id IS NULL OR s.last_hour < e.last_hour OR s.captured_at < $4 - interval '4 hours'
		ORDER BY s.captured_at ASC NULLS FIRST, e.created_at DESC, e.id
		LIMIT 20
	), horizons AS (
		SELECT hour FROM generate_series(1,48) hour
		UNION ALL SELECT hour FROM generate_series(72,720,24) hour
	), pending_jobs AS MATERIALIZED (
		SELECT created_at FROM jobs
		WHERE $5::bigint > 0 AND status IN ('pending','running','dead')
		  AND created_at >= to_timestamp((SELECT min(created_at) FROM due))
		  AND created_at < to_timestamp((SELECT max(cutoff) FROM due))
		  AND job_type IN ('derive_event_bundle','derive_event_relationships','project_reply_counts','project_reaction_events','project_repost_events','project_zap_receipts','rebuild_projection_scope')
	), contributions AS (
		SELECT d.id, e.created_at - d.created_at AS age, 1 AS reply, 0 AS reaction, 0 AS repost, 0 AS zap, 0::bigint AS sats
		FROM due d JOIN reply_count_contributions c ON c.target_event_id=d.id JOIN events e ON e.id=c.source_event_id
		WHERE e.created_at >= d.created_at AND e.created_at < d.cutoff AND NOT e.compact_reply
		UNION ALL
		SELECT d.id, r.created_at - d.created_at, 0, 1, 0, 0, 0
		FROM due d JOIN reaction_events r ON r.target_event_id=d.id
		WHERE r.created_at >= d.created_at AND r.created_at < d.cutoff
		UNION ALL
		SELECT d.id, r.created_at - d.created_at, 0, 0, 1, 0, 0
		FROM due d JOIN repost_events r ON r.target_event_id=d.id
		WHERE r.created_at >= d.created_at AND r.created_at < d.cutoff
		UNION ALL
		SELECT d.id, z.created_at - d.created_at, 0, 0, 0, 1, z.amount_sats
		FROM due d JOIN zap_receipts z ON z.event_id=d.id
		WHERE z.created_at >= d.created_at AND z.created_at < d.cutoff
	), by_hour AS (
		SELECT id, CASE WHEN age < 172800 THEN age / 3600 + 1 ELSE (age / 86400 + 1) * 24 END AS hour,
		       sum(reply) AS replies, sum(reaction) AS reactions, sum(repost) AS reposts, sum(zap) AS zaps, sum(sats) AS sats
		FROM contributions
		GROUP BY 1,2
	), cumulative AS (
		SELECT d.id, h.hour,
		       $5::bigint > 0 AND d.created_at >= $5
		         AND (pending.first_at IS NULL OR pending.first_at >= to_timestamp(d.created_at + h.hour * 3600)) AS covered,
		       coalesce(sum(b.replies) OVER curve,0) AS replies,
		       coalesce(sum(b.reactions) OVER curve,0) AS reactions,
		       coalesce(sum(b.reposts) OVER curve,0) AS reposts,
		       coalesce(sum(b.zaps) OVER curve,0) AS zaps,
		       coalesce(sum(b.sats) OVER curve,0) AS sats
		FROM due d
		JOIN horizons h ON h.hour <= d.last_hour
		LEFT JOIN by_hour b ON b.id=d.id AND b.hour=h.hour
		LEFT JOIN LATERAL (
			SELECT min(created_at) AS first_at FROM pending_jobs WHERE created_at >= to_timestamp(d.created_at)
		) pending ON true
		WINDOW curve AS (PARTITION BY d.id ORDER BY h.hour ROWS UNBOUNDED PRECEDING)
	)
	INSERT INTO creator_post_age_series (event_id,captured_at,last_hour,points)
	SELECT id, $4, max(hour), jsonb_agg(to_jsonb(cumulative) - 'id' ORDER BY hour)
	FROM cumulative GROUP BY id
	ON CONFLICT (event_id) DO UPDATE SET
	  captured_at=excluded.captured_at, last_hour=excluded.last_hour, points=excluded.points
	WHERE creator_post_age_series.captured_at < excluded.captured_at
`

const creatorPostFormat = `CASE WHEN nd.has_video THEN 'video'
	WHEN nd.has_image THEN 'image' WHEN nd.has_link THEN 'link' ELSE 'text' END`

const creatorPostAgeRead = `
	WITH focal AS (
		SELECT e.id, e.created_at, CASE WHEN e.kind=30023 THEN 'article' ELSE ` + creatorPostFormat + ` END AS format
		FROM events e LEFT JOIN note_discovery_stats nd ON nd.event_id=e.id
		WHERE e.id=$2 AND e.pubkey=$1 AND e.kind=$3 AND NOT e.compact_reply
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=e.id)
	), peers AS (
		SELECT e.id,e.created_at,` + creatorPostFormat + ` AS format
		FROM focal f JOIN events e ON e.pubkey=$1 AND e.kind=1 AND $3=1
		  AND e.created_at < f.created_at AND e.created_at >= f.created_at-90*86400
		JOIN creator_post_age_series s ON s.event_id=e.id
		LEFT JOIN note_discovery_stats nd ON nd.event_id=e.id
		WHERE NOT e.compact_reply AND ` + creatorPostFormat + `=f.format
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=e.id)
		ORDER BY e.created_at DESC,e.id ASC LIMIT 24
	)
	SELECT e.id,e.created_at,e.format,s.captured_at,coalesce(s.points,'[]'::jsonb)
	FROM (SELECT * FROM focal UNION ALL SELECT * FROM peers) e
	LEFT JOIN creator_post_age_series s ON s.event_id=e.id
	ORDER BY (e.id=$2) DESC,e.created_at DESC,e.id ASC
`
