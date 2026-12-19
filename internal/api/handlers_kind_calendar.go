package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	kindCalendarRetention = time.Minute
	kindCalendarBudget    = 8 * time.Second
	kindCalendarScope     = "legacy_recorded_rollups"
)

type kindCalendarRefresh struct {
	mu      sync.Mutex
	busy    bool
	nextTry time.Time
}

type kindCalendarRow struct {
	Kind                    int    `json:"kind"`
	EventCount              int64  `json:"event_count"`
	AuthorDays              int64  `json:"author_days"`
	RetainedDistinctAuthors *int64 `json:"retained_distinct_authors"`
	ObservedDistinctAuthors *int64 `json:"observed_distinct_authors"`
	DistinctAuthors         *int64 `json:"distinct_authors"`
	MembershipEvidence      string `json:"membership_evidence"`
}

type kindCalendarResult struct {
	Start             string            `json:"window_start"`
	End               string            `json:"window_end_exclusive"`
	Calendar          string            `json:"calendar"`
	CountScope        string            `json:"count_scope"`
	Coverage          map[string]string `json:"coverage"`
	MissingTotalDates []string          `json:"missing_total_dates"`
	State             string            `json:"state"`
	Stale             bool              `json:"stale"`
	AsOf              *time.Time        `json:"as_of"`
	Revision          string            `json:"revision"`
	Kinds             []kindCalendarRow `json:"kinds"`
}

func newKindCalendar(end time.Time, days int) kindCalendarResult {
	return kindCalendarResult{
		Start: end.AddDate(0, 0, -days).Format(time.DateOnly),
		End:   end.Format(time.DateOnly), Calendar: "UTC", CountScope: kindCalendarScope,
		Coverage: map[string]string{"stored_events": "unknown", "census_events": "unknown", "state": "unknown"},
		State:    "unavailable", Kinds: []kindCalendarRow{}, MissingTotalDates: []string{},
	}
}

func (h Handlers) GetKindStatsV2(w http.ResponseWriter, r *http.Request) {
	days := 7
	switch r.URL.Query().Get("window") {
	case "1d":
		days = 1
	case "", "7d":
	case "30d":
		days = 30
	default:
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "window must be one of 1d, 7d, 30d")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	now := time.Now().UTC()
	end := now.Truncate(24 * time.Hour)
	result := newKindCalendar(end, days)
	if h.kindCalendar != nil && h.discoveryCache != nil {
		key := kindCalendarCacheKey(end)
		payload, fresh, ok := h.discoveryCache.get(key)
		if ok {
			var windows map[int]kindCalendarResult
			if json.Unmarshal(payload, &windows) == nil {
				if window, present := windows[days]; present && window.End == result.End {
					result = window
					result.Stale = !fresh
				}
			}
		}
		if !fresh {
			h.refreshKindCalendar(now, end, key)
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func kindCalendarCacheKey(end time.Time) string {
	return "kind-calendar:" + kindCalendarScope + ":" + end.Format(time.DateOnly)
}

func (h Handlers) refreshKindCalendar(now, end time.Time, key string) {
	refresh := h.kindCalendar
	refresh.mu.Lock()
	if refresh.busy || now.Before(refresh.nextTry) || !h.kindCalendarHasCapacity() {
		refresh.mu.Unlock()
		return
	}
	refresh.busy = true
	refresh.nextTry = now.Add(kindCalendarRetention)
	refresh.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), kindCalendarBudget)
		defer cancel()
		defer func() {
			refresh.mu.Lock()
			refresh.busy = false
			refresh.mu.Unlock()
		}()

		windows, err := h.buildKindCalendar(ctx, end)
		if err != nil || !time.Now().UTC().Truncate(24*time.Hour).Equal(end) {
			return
		}
		payload, err := json.Marshal(windows)
		if err == nil {
			h.discoveryCache.set(key, payload, kindCalendarRetention)
		}
	}()
}

func (h Handlers) kindCalendarHasCapacity() bool {
	if h.pool == nil || h.kindCalendarPool == nil || h.kindCalendarPool == h.pool {
		return false
	}
	stats := h.pool.Stat()
	return stats.MaxConns() >= 3 && stats.AcquiredConns() < stats.MaxConns()-2
}

type kindCalendarFacts struct {
	events  [30]int64
	authors [30]int64
	members [30]int64
	union   [3]int64
}

func (h Handlers) buildKindCalendar(ctx context.Context, end time.Time) (map[int]kindCalendarResult, error) {
	if !h.kindCalendarHasCapacity() {
		return nil, fmt.Errorf("calendar refresh unavailable under database pressure")
	}
	tx, err := h.kindCalendarPool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(ctx, `
		SET LOCAL work_mem='16MB';
		SET LOCAL statement_timeout='1200ms';
		SET LOCAL lock_timeout='100ms';
		SET LOCAL max_parallel_workers_per_gather=0;
		SET LOCAL jit=off
	`); err != nil {
		return nil, err
	}
	var scratchKB int
	if err := tx.QueryRow(ctx, "SELECT setting::int FROM pg_settings WHERE name='temp_file_limit'").Scan(&scratchKB); err != nil {
		return nil, err
	}
	if scratchKB < 0 || scratchKB > 16*1024 {
		// Abort before querying if a hard bound cannot be established.
		if _, err := tx.Exec(ctx, "SET LOCAL temp_file_limit='16MB'"); err != nil {
			return nil, err
		}
	}
	start := end.AddDate(0, 0, -30)
	firstDay, endDay := start.Format(time.DateOnly), end.Format(time.DateOnly)
	facts := map[int]*kindCalendarFacts{}
	var totalDates [30]bool
	rows, err := tx.Query(ctx, `
		SELECT day-$1::date,kind,event_count,unique_authors FROM kind_activity_daily
		 WHERE day >= $1::date AND day < $2::date
		 ORDER BY day,kind LIMIT 30001
	`, firstDay, endDay)
	if err != nil {
		return nil, err
	}
	totals := 0
	for rows.Next() {
		var d, k int
		var events, authors int64
		if err := rows.Scan(&d, &k, &events, &authors); err != nil {
			rows.Close()
			return nil, err
		}
		totals++
		if totals > 30000 {
			rows.Close()
			return nil, fmt.Errorf("calendar rollup row limit exceeded")
		}
		if facts[k] == nil {
			facts[k] = &kindCalendarFacts{}
		}
		facts[k].events[d], facts[k].authors[d] = events, authors
		totalDates[d] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Scan bounded lexical ranges using the existing (day,kind,pubkey)
	// index. Preserve the DB collation, and include both open-ended ranges
	// so that legacy strings cannot disappear from the retained counts.
	var bounds []string
	if err := tx.QueryRow(ctx, "SELECT array_agg(v ORDER BY v) FROM unnest($1::text[]) v",
		[]string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"}).Scan(&bounds); err != nil {
		return nil, err
	}
	// Fetch observed kinds by probing successive PK prefixes per date. This
	// also detects membership-only kinds, without a full distinct table scan.
	kindLimit := 0
	for day := start; day.Before(end); day = day.AddDate(0, 0, 1) {
		d := day.Format(time.DateOnly)
		found, err := tx.Query(ctx, `
			WITH RECURSIVE kinds(kind) AS (
			  (SELECT kind FROM kind_author_daily WHERE day=$1::date ORDER BY kind LIMIT 1)
			  UNION ALL
			  SELECT nxt.kind FROM kinds k CROSS JOIN LATERAL (
			    SELECT kind FROM kind_author_daily WHERE day=$1::date AND kind>k.kind ORDER BY kind LIMIT 1
			  ) nxt
			)
			SELECT kind FROM kinds LIMIT 1001
		`, d)
		if err != nil {
			return nil, err
		}
		foundToday := 0
		for found.Next() {
			var k int
			if err := found.Scan(&k); err != nil {
				found.Close()
				return nil, err
			}
			kindLimit++
			foundToday++
			if kindLimit > 30000 || foundToday > 1000 {
				found.Close()
				return nil, fmt.Errorf("calendar membership kind limit exceeded")
			}
			if facts[k] == nil {
				facts[k] = &kindCalendarFacts{}
			}
		}
		if err := found.Err(); err != nil {
			return nil, err
		}
	}
	if len(facts) > 1024 {
		return nil, fmt.Errorf("calendar distinct kind limit exceeded")
	}
	kinds := make([]int, 0, len(facts))
	for k := range facts {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	for _, kind := range kinds {
		for i := 0; i <= len(bounds); i++ {
			if !h.kindCalendarHasCapacity() {
				return nil, fmt.Errorf("calendar refresh paused by pool pressure")
			}
			var q strings.Builder
			args := []any{firstDay, kind}
			q.WriteString(`
				WITH m AS MATERIALIZED (
				  SELECT pubkey,day FROM generate_series(0,29) dates(i)
				  CROSS JOIN LATERAL (
				    SELECT pubkey,day FROM kind_author_daily
				    WHERE day=$1::date+dates.i AND kind=$2
			`)
			if i > 0 {
				args = append(args, bounds[i-1])
				fmt.Fprintf(&q, " AND pubkey >= $%d", len(args))
			}
			if i < len(bounds) {
				args = append(args, bounds[i])
				fmt.Fprintf(&q, " AND pubkey < $%d", len(args))
			}
			q.WriteString(`
				    OFFSET 0
				  ) q
				), last AS (SELECT max(day) d FROM m GROUP BY pubkey),
				   daily AS (SELECT day, count(*) n FROM m GROUP BY day)
				SELECT count(*) FILTER(WHERE d >= $1::date+29),
				       count(*) FILTER(WHERE d >= $1::date+23),count(*),
				       (SELECT array_agg(coalesce(n,0) ORDER BY i)
				            FROM generate_series(0,29) dates(i) LEFT JOIN daily ON day=$1::date+i)
				FROM last
			`)
			var one, seven, thirty int64
			var membership []int64
			if err := tx.QueryRow(ctx, q.String(), args...).Scan(&one, &seven, &thirty, &membership); err != nil {
				return nil, err
			}
			f := facts[kind]
			f.union[0] += one
			f.union[1] += seven
			f.union[2] += thirty
			for i, n := range membership {
				f.members[i] += n
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return compileKindCalendar(start, end, time.Now().UTC(), kinds, facts, totalDates)
}

func compileKindCalendar(start, end, asOf time.Time, kinds []int, facts map[int]*kindCalendarFacts, totalDates [30]bool) (map[int]kindCalendarResult, error) {
	windows := make(map[int]kindCalendarResult, 3)
	for wi, days := range []int{1, 7, 30} {
		result := newKindCalendar(end, days)
		result.State = "recorded"
		result.AsOf = &asOf
		for i := 30 - days; i < 30; i++ {
			if !totalDates[i] {
				result.MissingTotalDates = append(result.MissingTotalDates, start.AddDate(0, 0, i).Format(time.DateOnly))
			}
		}
		for _, k := range kinds {
			f := facts[k]
			row := kindCalendarRow{Kind: k, MembershipEvidence: "reconciled_cardinalities"}
			for i := 30 - days; i < 30; i++ {
				row.EventCount += f.events[i]
				row.AuthorDays += f.authors[i]
				if f.authors[i] != f.members[i] || f.authors[i] < 0 || f.events[i] < f.authors[i] {
					row.MembershipEvidence = "partial"
				}
			}
			distinct := f.union[wi]
			if row.EventCount == 0 && row.AuthorDays == 0 && distinct == 0 {
				continue
			}
			row.RetainedDistinctAuthors = &distinct
			result.Kinds = append(result.Kinds, row)
		}
		// A content digest is independent of request order or wall time. It
		// represents one consistent local snapshot and does not attest coverage.
		result.AsOf = nil
		body, err := json.Marshal(result)
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(body)
		result.Revision = hex.EncodeToString(digest[:])
		result.AsOf = &asOf
		windows[days] = result
	}
	return windows, nil
}
