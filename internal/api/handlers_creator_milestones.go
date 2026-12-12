package api

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

type creatorMilestone struct {
	EventID    string    `json:"id"`
	CreatedAt  int64     `json:"created_at"`
	Format     string    `json:"format"`
	Hours      int16     `json:"hours"`
	Covered    bool      `json:"covered"`
	CapturedAt time.Time `json:"captured_at"`
	Replies    int64     `json:"replies"`
	Reactions  int64     `json:"reactions"`
	Reposts    int64     `json:"reposts"`
	Zaps       int64     `json:"zaps"`
	Sats       int64     `json:"sats"`
}

func creatorKey(value string) bool {
	b, err := hex.DecodeString(value)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == value
}

func creatorContentKind(r *http.Request) (int, bool) {
	switch r.URL.Query().Get("kind") {
	case "", "1":
		return 1, true
	case "30023":
		return 30023, true
	default:
		return 0, false
	}
}

func (h Handlers) GetCreatorMilestones(w http.ResponseWriter, r *http.Request) {
	pubkey, selected := r.PathValue("pubkey"), r.URL.Query().Get("event")
	kind, validKind := creatorContentKind(r)
	if !validKind || !creatorKey(pubkey) || (selected != "" && !creatorKey(selected)) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected hex public key, optional event ID and a supported content kind")
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "creator milestones unavailable")
		return
	}
	now := time.Now().UTC()
	retainedSince, coveredSince, err := creatorMeasurementWindow(now)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "engagement retention invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	items, err := h.creatorMilestones(ctx, pubkey, selected, now, retainedSince, coveredSince, kind)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "creator milestones could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"pubkey": pubkey, "selected": selected, "items": items})
}

func creatorMeasurementWindow(now time.Time) (int64, int64, error) {
	retention := 32 * 24 * time.Hour
	if raw := os.Getenv("WORKER_RETENTION_ENGAGEMENT_MAX_AGE"); raw != "" {
		configured, err := time.ParseDuration(raw)
		if err != nil || configured <= 0 {
			return 0, 0, errors.New("engagement retention invalid")
		}
		retention = min(retention, configured)
	}
	// The guard keeps reads away from the raw purge frontier while the worker is
	// processing concurrent deletions. Missing coverage remains observational.
	retainedSince := now.Add(-retention).Add(time.Hour).Unix()
	var coveredSince int64
	if covered, err := time.Parse(time.RFC3339, os.Getenv("ANALYTICS_WEEKLY_COVERAGE_START")); err == nil {
		coveredSince = covered.Unix()
	}
	return retainedSince, coveredSince, nil
}

func (h Handlers) creatorMilestones(ctx context.Context, pubkey, selected string, now time.Time, retainedSince, coveredSince int64, kind int) ([]creatorMilestone, error) {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	args := []any{pubkey, selected, now.Add(-90 * 24 * time.Hour).Unix(), kind}
	capture := append(append([]any{}, args...), retainedSince, now, coveredSince)
	if _, err := tx.Exec(ctx, creatorMilestoneCandidates+creatorMilestoneCapture, capture...); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, creatorMilestoneCandidates+creatorMilestoneResults, args...)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (v creatorMilestone, err error) {
		err = row.Scan(&v.EventID, &v.CreatedAt, &v.Format, &v.Hours, &v.Covered, &v.CapturedAt, &v.Replies, &v.Reactions, &v.Reposts, &v.Zaps, &v.Sats)
		return
	})
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	if items == nil {
		items = []creatorMilestone{}
	}
	return items, nil
}

const creatorMilestoneCandidates = `
	WITH selected AS (
		SELECT id, created_at FROM events WHERE id=$2 AND pubkey=$1 AND kind=$4
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=events.id)
	),
	recent AS (
		SELECT e.id, e.created_at
		FROM events e
		WHERE e.pubkey=$1 AND e.kind=$4 AND e.created_at >= $3 AND e.id<>$2
		  AND NOT e.compact_reply
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=e.id)
		  AND ($2='' OR e.created_at < (SELECT created_at FROM selected))
		ORDER BY e.created_at DESC, e.id DESC LIMIT 100
	),
	candidates AS MATERIALIZED (
		SELECT * FROM selected UNION ALL SELECT * FROM recent
	)
`

const creatorMilestoneCapture = `
	, due AS MATERIALIZED (
		SELECT c.*, h.hours
		FROM candidates c CROSS JOIN (VALUES (1::smallint),(24::smallint),(168::smallint)) h(hours)
		LEFT JOIN creator_event_milestones m ON m.event_id=c.id AND m.hours=h.hours
		WHERE c.created_at >= $5
		  AND to_timestamp(c.created_at + h.hours * 3600) <= $6::timestamptz - interval '20 minutes'
		  AND (m.captured_at IS NULL OR m.captured_at < $6::timestamptz - interval '2 hours')
	)
	INSERT INTO creator_event_milestones (event_id,hours,covered,captured_at,replies,reactions,reposts,zaps,sats)
	SELECT d.id, d.hours,
	       $7::bigint > 0 AND d.created_at >= $7
	       AND NOT EXISTS (
	         SELECT 1 FROM jobs WHERE status IN ('pending','running','dead')
	           AND created_at >= to_timestamp(d.created_at)
	           AND created_at < to_timestamp(d.created_at + d.hours*3600)
	           AND job_type IN ('derive_event_bundle','derive_event_relationships','project_reply_counts','project_reaction_events','project_repost_events','project_zap_receipts','rebuild_projection_scope')
	       ),
	       $6,
	       (SELECT COUNT(*) FROM reply_count_contributions c JOIN events e ON e.id=c.source_event_id
	        WHERE c.target_event_id=d.id AND e.created_at >= d.created_at AND e.created_at < d.created_at+d.hours*3600 AND NOT e.compact_reply),
	       (SELECT COUNT(*) FROM reaction_events
	        WHERE target_event_id=d.id AND created_at >= d.created_at AND created_at < d.created_at+d.hours*3600),
	       (SELECT COUNT(*) FROM repost_events
	        WHERE target_event_id=d.id AND created_at >= d.created_at AND created_at < d.created_at+d.hours*3600),
	       z.count, z.sats
	FROM due d CROSS JOIN LATERAL (
		SELECT COUNT(*) AS count, COALESCE(SUM(amount_sats),0)::bigint AS sats
		FROM zap_receipts WHERE event_id=d.id AND created_at >= d.created_at AND created_at < d.created_at+d.hours*3600
	) z
	ON CONFLICT (event_id,hours) DO UPDATE SET
	  covered=excluded.covered, captured_at=excluded.captured_at,
	  replies=excluded.replies, reactions=excluded.reactions, reposts=excluded.reposts,
	  zaps=excluded.zaps, sats=excluded.sats
	WHERE creator_event_milestones.captured_at < excluded.captured_at
`

const creatorMilestoneResults = `
	SELECT c.id,c.created_at,
	       CASE WHEN $4::int = 30023 THEN 'article' ELSE ` + creatorPostFormat + ` END,
	       m.hours,m.covered,m.captured_at,m.replies,m.reactions,m.reposts,m.zaps,m.sats
	FROM candidates c JOIN creator_event_milestones m ON m.event_id=c.id
	LEFT JOIN note_discovery_stats nd ON nd.event_id=c.id
	ORDER BY c.created_at DESC,c.id ASC,m.hours ASC
`
