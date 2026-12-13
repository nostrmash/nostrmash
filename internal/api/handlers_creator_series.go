package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/jobs"
)

const (
	seriesReplyLimit      = 10000
	seriesMinimumAccounts = 5
)

var seriesTopicPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
var seriesProjectionJobs = []string{
	jobs.JobTypeDeriveEventBundle, jobs.JobTypeDeriveEventRelationships,
	jobs.JobTypeProjectReplyCounts, jobs.JobTypeUpdateThreadProjection,
	jobs.JobTypeRepairUnresolvedRefs, jobs.JobTypeRebuildProjectionScope,
}

type seriesWindow struct {
	LookbackStart int64 `json:"lookback_start"`
	Start         int64 `json:"start"`
	End           int64 `json:"end"`
}

type seriesInstallment struct {
	ID      string `json:"id"`
	At      int64  `json:"at"`
	Excerpt string `json:"excerpt"`
	Replies int64  `json:"replies"`
}

type creatorSeries struct {
	seriesWindow
	Pubkey           string               `json:"pubkey"`
	Topic            string               `json:"topic"`
	Definition       string               `json:"definition"`
	CapturedAt       time.Time            `json:"captured_at"`
	Status           string               `json:"status"`
	LookbackStatus   string               `json:"lookback_status"`
	Suppressed       bool                 `json:"suppressed"`
	Accounts         *int64               `json:"accounts"`
	MultipleNotes    *int64               `json:"multiple_notes"`
	Returning        *int64               `json:"returning"`
	FirstObserved    *int64               `json:"first_observed"`
	InstallmentCount *int64               `json:"installment_count"`
	Installments     []seriesInstallment  `json:"installments"`
	Across           *acrossCreatorSeries `json:"across_series,omitempty"`
}

func parseSeriesWindow(query url.Values, now int64) (seriesWindow, bool) {
	lookback, lookbackErr := strconv.ParseInt(query.Get("lookback_start"), 10, 64)
	start, startErr := strconv.ParseInt(query.Get("start"), 10, 64)
	end, endErr := strconv.ParseInt(query.Get("end"), 10, 64)
	valid := lookbackErr == nil && startErr == nil && endErr == nil &&
		lookback >= now-33*86400 && lookback < start && start < end && end <= now &&
		start-lookback >= 13*86400 && start-lookback <= 15*86400 &&
		end-start >= 6*86400 && end-start <= 8*86400
	return seriesWindow{LookbackStart: lookback, Start: start, End: end}, valid
}

func (h Handlers) GetCreatorSeries(w http.ResponseWriter, r *http.Request) {
	pubkey := r.PathValue("pubkey")
	query := r.URL.Query()
	topic := normalizedSeriesTopic(query.Get("topic"))
	prior := normalizedSeriesTopic(query.Get("prior_topic"))
	now := time.Now().UTC().Truncate(time.Second)
	period, valid := parseSeriesWindow(query, now.Unix())
	if !creatorKey(pubkey) || !valid || !validSeriesTopic(topic) ||
		(query.Has("prior_topic") && (!validSeriesTopic(prior) || prior == topic)) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a creator, hashtag, completed seven-day interval and preceding 14-day lookback")
		return
	}
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "series participation is unavailable")
		return
	}
	retained, covered, err := creatorMeasurementWindow(now)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "engagement retention invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	windows, _ := h.analyticsVerifiedWindows(ctx, retained)
	out, err := h.readCreatorSeries(ctx, pubkey, topic, period, now, retained, covered, seriesReplyLimit, windows)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "series participation could not be read")
		return
	}
	if prior != "" {
		out.Across = h.readAcrossCreatorSeries(ctx, pubkey, topic, prior, period, retained, now.Add(-20*time.Minute).Unix(), windows)
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, out)
}

func normalizedSeriesTopic(input string) string {
	return strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(input), "#")))
}

func validSeriesTopic(value string) bool {
	return seriesTopicPattern.MatchString(value) && strings.Trim(value, "0123456789") != ""
}

func (h Handlers) readCreatorSeries(ctx context.Context, pubkey, topic string, period seriesWindow, now time.Time, retained, covered int64, limit int, windows ...string) (creatorSeries, error) {
	out := creatorSeries{seriesWindow: period, Pubkey: pubkey, Topic: topic,
		Definition: "series-direct-replies-v1", CapturedAt: now, Installments: []seriesInstallment{}}
	var accounts, multiple, returning, installments int64
	var works []byte
	err := h.pool.QueryRow(ctx, creatorSeriesSQL, pubkey, topic, period.LookbackStart, period.Start, period.End,
		retained, covered, now.Add(-20*time.Minute).Unix(), seriesProjectionJobs, limit, verifiedRanges(windows)).Scan(
		&out.Status, &out.LookbackStatus, &accounts, &multiple, &returning, &installments, &works)
	if err != nil || (out.Status != "covered" && out.Status != "observed") {
		return out, err
	}
	// Suppress the complement as well: publishing an aggregate alongside one
	// side of a split would otherwise identify the size of the smaller side.
	if accounts > 0 && accounts < seriesMinimumAccounts {
		out.Suppressed = true
		return out, nil
	}
	out.Accounts, out.InstallmentCount = &accounts, &installments
	if seriesSplitAllowed(accounts, multiple) && (out.Status == "covered" || multiple > 0) {
		out.MultipleNotes = &multiple
	}
	if out.Status == "covered" && out.LookbackStatus == "covered" && seriesSplitAllowed(accounts, returning) {
		first := accounts - returning
		out.Returning, out.FirstObserved = &returning, &first
	}
	return out, json.Unmarshal(works, &out.Installments)
}

func seriesSplitAllowed(total, part int64) bool {
	rest := total - part
	return (part == 0 || part >= seriesMinimumAccounts) && (rest == 0 || rest >= seriesMinimumAccounts)
}

const creatorSeriesSQL = `
	WITH windows(period, start_at, end_at) AS (
		VALUES ('current', $4::bigint, $5::bigint), ('lookback', $3::bigint, $4::bigint)
	), contributions AS MATERIALIZED (
		SELECT w.period, eligible.actor, eligible.note
		FROM windows w CROSS JOIN LATERAL (
			SELECT c.source_pubkey AS actor, c.target_event_id AS note
			FROM reply_count_contributions c
			JOIN events reply ON reply.id=c.source_event_id
			JOIN events parent ON parent.id=c.target_event_id
			JOIN event_hashtags tag ON tag.event_id=parent.id AND tag.hashtag=$2 AND tag.author_pubkey=$1
			WHERE w.start_at >= $6::bigint
			  AND c.target_pubkey=$1 AND c.source_pubkey<>$1
			  AND c.source_created_at >= w.start_at AND c.source_created_at < w.end_at
			  AND parent.pubkey=$1 AND parent.kind=1 AND NOT parent.compact_reply
			  AND reply.kind=1 AND NOT reply.compact_reply
			  AND EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=reply.id AND t.parent_event_id=parent.id)
			  AND NOT EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=parent.id)
			LIMIT ($10::int+1)
		) eligible
	), coverage AS (
		SELECT w.period, CASE
			WHEN w.start_at < $6 THEN 'unavailable'
			WHEN count(c.period) > $10 THEN 'limited'
			WHEN (($7::bigint > 0 AND w.start_at >= $7) OR $11::int8multirange @> int8range(w.start_at,w.end_at,'[)')) AND w.end_at <= $8::bigint
			  AND NOT EXISTS (SELECT 1 FROM jobs WHERE status IN ('pending','running','dead')
			    AND created_at >= to_timestamp(w.start_at) AND created_at < to_timestamp(w.end_at)
			    AND job_type=ANY($9::text[])) THEN 'covered'
			WHEN count(c.period) > 0 THEN 'observed'
			ELSE 'pending' END AS status
		FROM windows w LEFT JOIN contributions c USING(period)
		GROUP BY w.period,w.start_at,w.end_at
	), current_accounts AS (
		SELECT actor,count(DISTINCT note) AS notes
		FROM contributions WHERE period='current' GROUP BY actor
	), earlier_accounts AS (
		SELECT DISTINCT actor FROM contributions WHERE period='lookback'
	), participants AS (
		SELECT count(*) AS accounts, count(*) FILTER (WHERE a.notes >= 2) AS multiple,
		       count(e.actor) AS returning_accounts
		FROM current_accounts a LEFT JOIN earlier_accounts e USING(actor)
	), by_note AS (
		SELECT note,count(*) AS replies FROM contributions WHERE period='current' GROUP BY note
	), ranked AS (
		SELECT b.note AS id,e.created_at AS at,left(e.content,160) AS excerpt,b.replies
		FROM by_note b JOIN events e ON e.id=b.note
		ORDER BY b.replies DESC,e.created_at DESC,b.note LIMIT 8
	)
	SELECT (SELECT status FROM coverage WHERE period='current'),(SELECT status FROM coverage WHERE period='lookback'),
	       accounts,multiple,returning_accounts,(SELECT count(*) FROM by_note),
	       coalesce((SELECT jsonb_agg(to_jsonb(ranked) ORDER BY replies DESC,at DESC,id) FROM ranked),'[]'::jsonb)
	FROM participants
`
