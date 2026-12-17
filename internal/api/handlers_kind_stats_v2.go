package api

import (
	"net/http"
	"strings"
	"time"
)

type kindDayEvidence struct {
	Stored string `json:"stored_events"`
	Census string `json:"census_events"`
	State  string `json:"state"`
}

type kindCalendarRow struct {
	Kind               int    `json:"kind"`
	EventCount         int64  `json:"event_count"`
	AuthorDays         int64  `json:"author_days"`
	DistinctAuthors    *int64 `json:"distinct_authors"`
	ObservedDistinct   *int64 `json:"observed_distinct_authors"`
	MembershipEvidence string `json:"membership_evidence"`
}

type kindCalendarResponse struct {
	WindowStart        string            `json:"window_start"`
	WindowEndExclusive string            `json:"window_end_exclusive"`
	Calendar           string            `json:"calendar"`
	CountScope         string            `json:"count_scope"`
	Coverage           kindDayEvidence   `json:"coverage"`
	Kinds              []kindCalendarRow `json:"kinds"`
}

// GetKindStatsV2 is the review candidate for the calendar-day API. The
// daily totals mix both lanes and keep no proof of complete coverage.
// An exact count of retained author memberships is reported separately.
func (h Handlers) GetKindStatsV2(w http.ResponseWriter, r *http.Request) {
	var days int
	switch strings.TrimSpace(r.URL.Query().Get("window")) {
	case "1d":
		days = 1
	case "", "7d":
		days = 7
	case "30d":
		days = 30
	default:
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "window must be one of 1d, 7d, 30d")
		return
	}
	if !h.requireStatsPool(w, r) {
		return
	}

	end := time.Now().UTC().Truncate(24 * time.Hour)
	start := end.AddDate(0, 0, -days)
	startDate, endDate := start.Format(time.DateOnly), end.Format(time.DateOnly)
	response := kindCalendarResponse{
		WindowStart: startDate, WindowEndExclusive: endDate,
		Calendar: "UTC", CountScope: "recorded_daily_rollup_observations",
		Coverage: kindDayEvidence{Stored: "unknown", Census: "unknown", State: "unknown"},
		Kinds:    []kindCalendarRow{},
	}
	h.writeKindCalendarRows(w, r, response)
}

func (h Handlers) writeKindCalendarRows(w http.ResponseWriter, r *http.Request, response kindCalendarResponse) {
	// Use a single statement snapshot for the lane presence and the
	// consistency check. Daily author-days are additive; distinct authors
	// must be counted from union membership across the whole interval.
	rows, err := h.pool.Query(r.Context(), `
		WITH totals AS MATERIALIZED (
			SELECT day,kind,event_count,unique_authors
			FROM kind_activity_daily WHERE day >= $1::date AND day < $2::date
		), members AS MATERIALIZED (
			SELECT day,kind,pubkey FROM kind_author_daily WHERE day >= $1::date AND day < $2::date
		), member_days AS (
			SELECT day,kind,count(*) AS authors FROM members GROUP BY day,kind
		), distinct_members AS (
			SELECT kind,count(DISTINCT pubkey) AS authors FROM members GROUP BY kind
		), reconciled AS (
			SELECT coalesce(t.kind,m.kind) AS kind,
			       coalesce(sum(t.event_count),0)::bigint AS events,
			       coalesce(sum(t.unique_authors),0)::bigint AS author_days,
			       bool_and(t.kind IS NOT NULL AND t.unique_authors=coalesce(m.authors,0)
			                AND t.event_count >= t.unique_authors AND t.unique_authors >= 0) AS membership_present
			FROM totals t FULL JOIN member_days m USING(day,kind)
			GROUP BY coalesce(t.kind,m.kind)
		), lanes AS (
			SELECT EXISTS (SELECT 1 FROM events e JOIN applied_stat_deltas d
			                 ON d.event_id=e.id AND d.projection='kind_activity'
			               WHERE e.created_at >= extract(epoch FROM ($1::date::timestamp AT TIME ZONE 'UTC'))::bigint
			                 AND e.created_at < extract(epoch FROM ($2::date::timestamp AT TIME ZONE 'UTC'))::bigint) AS stored,
			       EXISTS (SELECT 1 FROM kind_census_events WHERE seen_day >= $1::date AND seen_day < $2::date) AS census
		)
		SELECT r.kind,r.events,r.author_days,
		       CASE WHEN r.membership_present THEN coalesce(d.authors,0) END,
		       l.stored,l.census
		FROM lanes l LEFT JOIN reconciled r ON true LEFT JOIN distinct_members d ON d.kind=r.kind
		ORDER BY r.kind
	`, response.WindowStart, response.WindowEndExclusive)
	if err != nil {
		writeError(r.Context(), w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	defer rows.Close()
	for rows.Next() {
		var kind *int
		var events, authorDays, observed *int64
		var stored, census bool
		if err := rows.Scan(&kind, &events, &authorDays, &observed, &stored, &census); err != nil {
			writeError(r.Context(), w, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}
		if stored {
			response.Coverage.Stored = "partial"
		}
		if census {
			response.Coverage.Census = "partial"
		}
		if stored || census || kind != nil {
			response.Coverage.State = "partial"
		}
		if kind == nil {
			continue
		}
		row := kindCalendarRow{Kind: *kind, EventCount: *events, AuthorDays: *authorDays,
			ObservedDistinct: observed, MembershipEvidence: "unreconciled"}
		if observed != nil {
			row.MembershipEvidence = "reconciled_with_recorded_author_days"
		}
		response.Kinds = append(response.Kinds, row)
	}
	if err := rows.Err(); err != nil {
		writeError(r.Context(), w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, response)
}
