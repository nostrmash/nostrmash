package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestKindCalendarCompletedDatesAndRetainedUnion(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "kind calendar"), "kind_calendar")
	if err := dbmigrate.Migrate(ctx, pool, "calendar-test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO kind_author_daily(day,kind,pubkey)
		SELECT (now() AT TIME ZONE 'utc')::date + d,k,author FROM (VALUES
			(-2,1,'same-author'),(-1,1,'same-author'),(-1,1,'0000'),(-1,1,'zzzz'),
			(0,1,'today'),(1,1,'future'),(-1,7,'member-with-no-totals')
		) fixtures(d,k,author);
		INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
		SELECT day,kind,count(*),count(*) FROM kind_author_daily WHERE kind=1 GROUP BY day,kind;
	`); err != nil {
		t.Fatal(err)
	}
	foregroundConfig := pool.Config()
	foregroundConfig.MaxConns = 3
	foreground, err := pgxpool.NewWithConfig(ctx, foregroundConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(foreground.Close)
	h := Handlers{pool: foreground, kindCalendarPool: pool, discoveryCache: newDiscoveryResponseCache(8), kindCalendar: &kindCalendarRefresh{}}
	end := time.Now().UTC().Truncate(24 * time.Hour)
	foregroundConn, err := foreground.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, underPressure := h.buildKindCalendar(ctx, end)
	foregroundConn.Release()
	if underPressure == nil {
		t.Fatal("calendar queries began while foreground was out of headroom")
	}
	windows, err := h.buildKindCalendar(ctx, end)
	if err != nil {
		t.Fatal(err)
	}
	for days, expected := range map[int]int64{1: 3, 7: 4, 30: 4} {
		result := windows[days]
		if len(result.Kinds) != 2 || result.Coverage["state"] != "unknown" {
			t.Fatalf("unexpected window %d: %+v", days, result)
		}
		k := result.Kinds[0]
		if k.AuthorDays != expected || k.EventCount != expected || k.RetainedDistinctAuthors == nil ||
			*k.RetainedDistinctAuthors != 3 || k.ObservedDistinctAuthors != nil || k.DistinctAuthors != nil ||
			result.Kinds[1].MembershipEvidence != "partial" {
			t.Fatalf("window %d contradicts expected author-days or provenance: %+v", days, result)
		}
	}
	body, err := json.Marshal(windows)
	if err != nil {
		t.Fatal(err)
	}
	h.discoveryCache.set(kindCalendarCacheKey(end), body, time.Minute)
	w := httptest.NewRecorder()
	h.GetKindStatsV2(w, httptest.NewRequest(http.MethodGet, "/api/v2/discovery/stats/kinds?window=30d", nil))
	var actual kindCalendarResult
	if err := json.Unmarshal(w.Body.Bytes(), &actual); err != nil || w.Code != http.StatusOK || actual.Revision != windows[30].Revision {
		t.Fatalf("calendar cache read: HTTP %d %+v %v", w.Code, actual, err)
	}

	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	reader := pgx.Identifier{schema + "_reader"}.Sanitize()
	if _, err := pool.Exec(ctx, "CREATE ROLE "+reader+" NOLOGIN"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP OWNED BY "+reader+"; DROP ROLE "+reader); err != nil {
			t.Error(err)
		}
	})
	namespace := pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(ctx, "GRANT USAGE ON SCHEMA "+namespace+" TO "+reader+
		"; GRANT SELECT ON "+namespace+".kind_author_daily, "+namespace+".kind_activity_daily TO "+reader); err != nil {
		t.Fatal(err)
	}
	for _, ceiling := range []string{"16MB", "64MB"} {
		t.Run(ceiling, func(t *testing.T) {
			restricted := pool.Config()
			restricted.MaxConns = 1
			restricted.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
				_, err := conn.Exec(ctx, "SET temp_file_limit='"+ceiling+"'; SET ROLE "+reader)
				return err
			}
			background, err := pgxpool.NewWithConfig(t.Context(), restricted)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(background.Close)
			h.kindCalendarPool = background
			_, err = h.buildKindCalendar(t.Context(), end)
			if (err == nil) != (ceiling == "16MB") {
				t.Fatalf("calendar with scratch ceiling %s returned %v", ceiling, err)
			}
		})
	}
}

func TestKindCalendarMissAndInvalidWindow(t *testing.T) {
	h := Handlers{discoveryCache: newDiscoveryResponseCache(4), kindCalendar: &kindCalendarRefresh{}}
	for window, want := range map[string]int{"1d": http.StatusOK, "24h": http.StatusBadRequest, "31d": http.StatusBadRequest} {
		w := httptest.NewRecorder()
		h.GetKindStatsV2(w, httptest.NewRequest(http.MethodGet, "/api/v2/discovery/stats/kinds?window="+window, nil))
		if w.Code != want {
			t.Fatalf("window %s: got HTTP %d, want %d", window, w.Code, want)
		}
		if want == http.StatusOK {
			var actual kindCalendarResult
			if err := json.Unmarshal(w.Body.Bytes(), &actual); err != nil || actual.State != "unavailable" || actual.AsOf != nil {
				t.Fatalf("miss: %+v %v", actual, err)
			}
		}
	}
}
