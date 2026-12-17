package api

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestDurableMatureKindCalendar(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "mature calendar rehearsal"), "durable_calendar")
	if err := dbmigrate.Migrate(ctx, pool, "durable-rehearsal"); err != nil {
		t.Fatal(err)
	}
	end := time.Now().UTC().Truncate(24 * time.Hour)
	begin := time.Now()
	if _, err := pool.Exec(ctx, `
		INSERT INTO kind_author_daily(day,kind,pubkey)
		SELECT $1::date-30+d,i%16,encode(sha256(int4send(i+60000*d)),'hex')
		FROM generate_series(0,29) d CROSS JOIN generate_series(1,240000) i
	`, end.Format(time.DateOnly)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
	    INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
	    SELECT day,kind,count(*),count(*) FROM kind_author_daily GROUP BY day,kind;
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) kind_author_daily"); err != nil {
		t.Fatal(err)
	}
	t.Logf("7.2 million memberships loaded in %v", time.Since(begin))
	backgroundConfig := pool.Config()
	backgroundConfig.MaxConns = 1
	backgroundConfig.MinConns = 0
	backgroundConfig.MinIdleConns = 0
	background, err := pgxpool.NewWithConfig(ctx, backgroundConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(background.Close)
	h := Handlers{pool: pool, kindCalendarPool: background}
	for _, label := range []string{"first", "warm"} {
		run, cancel := context.WithTimeout(ctx, kindCalendarBudget)
		start := time.Now()
		windows, err := h.buildKindCalendar(run, end)
		cancel()
		t.Logf("%s real calendar refresh: %v", label, time.Since(start))
		if err != nil {
			t.Fatal(err)
		}
		for days, want := range map[int]int64{1: 15000, 7: 37500, 30: 123750} {
			for _, row := range windows[days].Kinds {
				if row.RetainedDistinctAuthors == nil || *row.RetainedDistinctAuthors != want ||
					row.AuthorDays != int64(days)*15000 || row.DistinctAuthors != nil {
					t.Fatalf("window=%d kind=%d has invalid result %+v", days, row.Kind, row)
				}
			}
			if len(windows[days].Kinds) != 16 {
				t.Fatalf("missing kind results for %d", days)
			}
		}
	}
}
