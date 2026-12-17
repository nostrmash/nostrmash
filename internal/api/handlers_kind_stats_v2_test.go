package api

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestKindCalendarStatsRetainedMembersAndIncompleteLanes(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "calendar kind stats"), "calendarkinds")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
		VALUES ('2026-03-08',1,3,1),('2026-03-09',1,2,2),('2026-03-10',1,20,1),
		       ('2026-03-08',3,2,2),('2026-03-09',4,1,1);
		INSERT INTO kind_author_daily(day,kind,pubkey)
		VALUES ('2026-03-08',1,'repeat'),('2026-03-09',1,'repeat'),('2026-03-09',1,'new'),
		       ('2026-03-10',1,'future'),('2026-03-08',3,'only-one-remains');
		INSERT INTO kind_census_events(event_id,kind,pubkey,created_at,seen_day)
		VALUES ('historical',1,'repeat',1772928000,'2026-03-08');
	`); err != nil {
		t.Fatal(err)
	}
	handler := Handlers{pool: pool}
	query := func() kindCalendarResponse {
		w := httptest.NewRecorder()
		handler.writeKindCalendarRows(w, httptest.NewRequest("GET", "/api/v2/discovery/stats/kinds", nil), kindCalendarResponse{
			WindowStart: "2026-03-08", WindowEndExclusive: "2026-03-10", Calendar: "UTC",
			Coverage: kindDayEvidence{Stored: "unknown", Census: "unknown", State: "unknown"},
		})
		var got kindCalendarResponse
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("status=%d body=%s err=%v", w.Code, w.Body, err)
		}
		return got
	}
	got := query()
	if got.Coverage != (kindDayEvidence{Stored: "unknown", Census: "partial", State: "partial"}) || len(got.Kinds) != 3 {
		t.Fatalf("unexpected coverage/result: %+v", got)
	}
	row := got.Kinds[0]
	if row.Kind != 1 || row.EventCount != 5 || row.AuthorDays != 3 || row.DistinctAuthors != nil || row.ObservedDistinct == nil || *row.ObservedDistinct != 2 {
		t.Fatalf("unexpected kind 1: %+v", row)
	}
	for _, row := range got.Kinds[1:] {
		if row.ObservedDistinct != nil || row.DistinctAuthors != nil {
			t.Fatalf("claimed distinct authors without reconciled membership: %+v", row)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES ('late','late-author',1,1773014400,'','','{}');
		INSERT INTO applied_stat_deltas(event_id,projection) VALUES ('late','kind_activity');
		INSERT INTO kind_author_daily(day,kind,pubkey) VALUES ('2026-03-09',1,'late-author');
		UPDATE kind_activity_daily SET event_count=event_count+1,unique_authors=unique_authors+1 WHERE day='2026-03-09' AND kind=1;
	`); err != nil {
		t.Fatal(err)
	}
	got = query()
	if got.Coverage.Stored != "partial" || got.Kinds[0].ObservedDistinct == nil || *got.Kinds[0].ObservedDistinct != 3 {
		t.Fatalf("late observation not reflected: %+v", got)
	}
}

func TestKindCalendarStatsWindowValidation(t *testing.T) {
	for _, window := range []string{"1d", "7d", "30d", "24h"} {
		t.Run(window, func(t *testing.T) {
			w := httptest.NewRecorder()
			handler := Handlers{}
			handler.GetKindStatsV2(w, httptest.NewRequest("GET", "/api/v2/discovery/stats/kinds?window="+window, nil))
			if window == "24h" && w.Code != 400 {
				t.Fatalf("accepted rolling window as calendar window: %d", w.Code)
			}
			if window != "24h" && w.Code == 400 {
				t.Fatalf("rejected calendar window: %d", w.Code)
			}
		})
	}
}

// The working set includes repeat authors across dates and kinds, a date
// outside the window, and rollup rows without either independent lane.
func TestKindCalendarStatsMaximumWindow(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "maximum kind window"), "calendar_max_kind")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	end := time.Now().UTC().Truncate(24 * time.Hour)
	if _, err := pool.Exec(ctx, `
		INSERT INTO kind_author_daily(day,kind,pubkey)
		SELECT $1::date - (day::int), kind, md5(author::text)
		FROM generate_series(0,30) AS day, generate_series(1,8) AS kind, generate_series(1,1000) AS author
	`, end.Format(time.DateOnly)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
		SELECT day,kind,count(*)*2,count(*) FROM kind_author_daily GROUP BY day,kind;
		ANALYZE kind_author_daily;
		ANALYZE kind_activity_daily;
	`); err != nil {
		t.Fatal(err)
	}
	handler := Handlers{pool: pool}
	w := httptest.NewRecorder()
	start := time.Now()
	handler.GetKindStatsV2(w, httptest.NewRequest("GET", "/api/v2/discovery/stats/kinds?window=30d", nil))
	t.Logf("calendar kind stats 240000 memberships elapsed=%s", time.Since(start))
	var got kindCalendarResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 {
		t.Fatalf("status=%d body=%s err=%v", w.Code, w.Body, err)
	}
	if got.Coverage != (kindDayEvidence{Stored: "unknown", Census: "unknown", State: "partial"}) ||
		len(got.Kinds) != 8 || got.WindowStart != end.AddDate(0, 0, -30).Format(time.DateOnly) ||
		got.WindowEndExclusive != end.Format(time.DateOnly) {
		t.Fatalf("unexpected maximum window: %+v", got)
	}
	for _, row := range got.Kinds {
		if row.AuthorDays != 30000 || row.EventCount != 60000 || row.DistinctAuthors != nil ||
			row.ObservedDistinct == nil || *row.ObservedDistinct != 1000 {
			t.Fatalf("unexpected maximum window counts: %+v", row)
		}
	}
}
