package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

type cohortQuery struct {
	Pubkey string `json:"pubkey"`
	Event  string `json:"event"`
	Hours  int    `json:"hours"`
	Metric string `json:"metric"`
	Format string `json:"format"`
}

type cohortNote struct {
	ID         string    `json:"id"`
	CreatedAt  int64     `json:"created_at"`
	Value      int64     `json:"value"`
	CapturedAt time.Time `json:"captured_at"`
}

type cohortCursor struct {
	Scope cohortQuery `json:"scope"`
	AsOf  int64       `json:"as_of"`
	After cohortNote  `json:"after"`
}

type cohortResponse struct {
	cohortQuery
	AsOf          time.Time    `json:"as_of"`
	From          int64        `json:"eligible_from"`
	Before        int64        `json:"eligible_before"`
	SubjectFormat string       `json:"subject_format"`
	SubjectValue  *int64       `json:"subject_value"`
	CapturedAt    *time.Time   `json:"subject_captured_at"`
	Eligible      int          `json:"eligible"`
	Excluded      int          `json:"excluded_uncovered"`
	Lower         *float64     `json:"lower_quartile"`
	Median        *float64     `json:"median"`
	Upper         *float64     `json:"upper_quartile"`
	Items         []cohortNote `json:"items"`
	NextCursor    string       `json:"next_cursor,omitempty"`
}

func readCohortCursor(raw string, query cohortQuery, now time.Time) (cohortCursor, bool) {
	if raw == "" {
		return cohortCursor{Scope: query, AsOf: now.Unix()}, true
	}
	if len(raw) > 1024 {
		return cohortCursor{}, false
	}
	value, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return cohortCursor{}, false
	}
	var cursor cohortCursor
	if err := json.Unmarshal(value, &cursor); err != nil || cursor.Scope != query ||
		!creatorKey(cursor.After.ID) || cursor.After.CreatedAt <= 0 || cursor.After.Value < 0 ||
		cursor.AsOf > now.Unix() || cursor.AsOf < now.Add(-time.Hour).Unix() {
		return cohortCursor{}, false
	}
	return cursor, true
}

func (h Handlers) GetCreatorCohort(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	hours, err := strconv.Atoi(values.Get("hours"))
	query := cohortQuery{
		Pubkey: r.PathValue("pubkey"), Event: values.Get("event"),
		Hours: hours, Metric: values.Get("metric"), Format: values.Get("format"),
	}
	if err != nil || (hours != 1 && hours != 24 && hours != 168) ||
		!creatorKey(query.Pubkey) || !creatorKey(query.Event) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected author, note, and a 1, 24, or 168 hour checkpoint")
		return
	}
	switch query.Metric {
	case "replies", "reactions", "reposts", "zaps", "sats":
	default:
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "invalid ranking metric")
		return
	}
	if query.Format != "same" && query.Format != "all" {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "format must be same or all")
		return
	}
	limit, err := parseBoundedPositiveInt(r, "limit", 12, 50)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "invalid page limit")
		return
	}
	cursor, ok := readCohortCursor(values.Get("cursor"), query, time.Now().UTC())
	if !ok {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "invalid cohort cursor")
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "creator cohort unavailable")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	result, err := h.creatorCohort(ctx, cursor, limit)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(ctx, w, http.StatusNotFound, "not_found", "original note was not found for this author")
		return
	}
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "creator cohort could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, result)
}

func (h Handlers) creatorCohort(ctx context.Context, cursor cohortCursor, limit int) (cohortResponse, error) {
	out := cohortResponse{cohortQuery: cursor.Scope, AsOf: time.Unix(cursor.AsOf, 0).UTC(), Items: []cohortNote{}}
	var rows []byte
	err := h.pool.QueryRow(ctx, creatorCohortRead,
		out.Pubkey, out.Event, out.Hours, out.Metric, out.Format, out.AsOf,
		cursor.After.ID, cursor.After.Value, cursor.After.CreatedAt, limit+1,
	).Scan(
		&out.From, &out.Before, &out.SubjectFormat, &out.SubjectValue, &out.CapturedAt,
		&out.Eligible, &out.Excluded, &out.Lower, &out.Median, &out.Upper, &rows,
	)
	if err != nil {
		return out, err
	}
	if err = json.Unmarshal(rows, &out.Items); err != nil {
		return out, err
	}
	if len(out.Items) > limit {
		out.Items = out.Items[:limit]
		cursor.After = out.Items[limit-1]
		next, err := json.Marshal(cursor)
		if err != nil {
			return out, err
		}
		out.NextCursor = base64.RawURLEncoding.EncodeToString(next)
	}
	return out, nil
}

const creatorCohortMetric = `CASE $4::text
	WHEN 'replies' THEN m.replies WHEN 'reactions' THEN m.reactions
	WHEN 'reposts' THEN m.reposts WHEN 'zaps' THEN m.zaps WHEN 'sats' THEN m.sats END`

const creatorCohortRead = `
	WITH focal AS MATERIALIZED (
		SELECT e.id,e.created_at,` + creatorPostFormat + ` AS format,
		       ` + creatorCohortMetric + ` AS value,m.captured_at
		FROM events e LEFT JOIN note_discovery_stats nd ON nd.event_id=e.id
		LEFT JOIN creator_event_milestones m ON m.event_id=e.id AND m.hours=$3::smallint
		  AND m.covered AND m.captured_at <= $6::timestamptz
		WHERE e.id=$2 AND e.pubkey=$1 AND e.kind=1 AND NOT e.compact_reply
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=e.id)
	), candidates AS MATERIALIZED (
		SELECT e.id,e.created_at,` + creatorCohortMetric + ` AS value,m.captured_at
		FROM focal f JOIN events e ON e.pubkey=$1 AND e.kind=1
		  AND e.created_at >= f.created_at-90*86400 AND e.created_at < f.created_at
		LEFT JOIN note_discovery_stats nd ON nd.event_id=e.id
		LEFT JOIN creator_event_milestones m ON m.event_id=e.id AND m.hours=$3::smallint
		  AND m.covered AND m.captured_at <= $6::timestamptz
		WHERE NOT e.compact_reply AND ($5::text='all' OR ` + creatorPostFormat + `=f.format)
		  AND NOT EXISTS (SELECT 1 FROM thread_edges WHERE child_event_id=e.id)
	), stats AS (
		SELECT count(value) AS eligible,count(*)-count(value) AS excluded,
		       CASE WHEN count(value)>=10 THEN percentile_cont(.25) WITHIN GROUP (ORDER BY value) END AS lower,
		       CASE WHEN count(value)>=10 THEN percentile_cont(.5) WITHIN GROUP (ORDER BY value) END AS median,
		       CASE WHEN count(value)>=10 THEN percentile_cont(.75) WITHIN GROUP (ORDER BY value) END AS upper
		FROM candidates
	), page AS (
		SELECT id,created_at,value,captured_at FROM candidates
		WHERE value IS NOT NULL AND (
			$7::text='' OR value<$8 OR (value=$8 AND (created_at<$9 OR (created_at=$9 AND id>$7)))
		)
		ORDER BY value DESC,created_at DESC,id ASC LIMIT $10
	)
	SELECT f.created_at-90*86400,f.created_at,f.format,f.value,f.captured_at,
	       s.eligible,s.excluded,s.lower,s.median,s.upper,
	       COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY value DESC,created_at DESC,id ASC) FROM page p),'[]')
	FROM focal f CROSS JOIN stats s
`
