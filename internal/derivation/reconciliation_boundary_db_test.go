package derivation

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestProfileDiscoveryPinnedAuthoredDayParity(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "pinned reconciliation"), "reconcile_cutoff")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	h := NewHandlers(pool)
	asOf := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	const author = "authored-day-fixture"
	for _, fixture := range []struct {
		id      string
		at      time.Time
		kind    int
		compact bool
	}{
		{"at-cutoff", asOf.Add(-7 * 24 * time.Hour), 1, false},
		{"before-cutoff", asOf.Add(-7*24*time.Hour - time.Second), 1, false},
		{"before-midnight", asOf.Add(-12*time.Hour - 20*time.Minute), 1, false},
		{"after-midnight", asOf.Add(-12*time.Hour + 25*time.Minute), 1, false},
		{"compact", asOf.Add(-3 * 24 * time.Hour), 1, true},
		{"oldest-compact", asOf.Add(-20 * 24 * time.Hour), 1, true},
		{"newest-compact", asOf.Add(-2 * time.Hour), 1, true},
		{"ephemeral", asOf.Add(-4 * 24 * time.Hour), 1059, false},
	} {
		if _, err := pool.Exec(ctx, `INSERT INTO events
			(id,pubkey,created_at,kind,sig,content,raw_json,compact_reply)
			VALUES ($1,$2,$3,$4,'','','{}',$5)`,
			fixture.id, author, fixture.at.Unix(), fixture.kind, fixture.compact); err != nil {
			t.Fatal(err)
		}
		if err := h.DeriveEventBundle(ctx, fixture.id); err != nil {
			t.Fatal(err)
		}
	}

	compare := func(zone string, cutoff time.Time, wantIncremental, wantFull [3]int) {
		t.Helper()
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT set_config('TimeZone',$1,true)`, zone); err != nil {
			t.Fatal(err)
		}
		incremental, err := loadProfileDualWindowMetricsIncrementalTx(ctx, tx, author, cutoff.Unix())
		if err != nil {
			t.Fatal(err)
		}
		full, err := loadProfileDualWindowMetricsTx(ctx, tx, author, cutoff.Unix())
		if err != nil {
			t.Fatal(err)
		}
		asDays := func(m profileDualWindowMetrics) [3]int {
			return [3]int{m.window24h.activeDays, m.window7d.activeDays, m.window30d.activeDays}
		}
		if asDays(incremental) != wantIncremental || asDays(full) != wantFull {
			t.Errorf("%s at %s: incremental days=%v, full days=%v; want %v and %v",
				zone, cutoff, asDays(incremental), asDays(full), wantIncremental, wantFull)
		}
	}
	compare("UTC", asOf, [3]int{2, 3, 3}, [3]int{2, 3, 3})
	compare("America/Los_Angeles", asOf, [3]int{2, 3, 3}, [3]int{2, 3, 3})
	compare("UTC", asOf.Add(time.Hour), [3]int{2, 2, 3}, [3]int{2, 2, 3})

	mismatches, err := h.reconcilePubkey(ctx, author, asOf.Unix())
	if err != nil || len(mismatches) != 0 {
		t.Errorf("same-input comparisons diverged for compact or ephemeral authorship: %+v, %v", mismatches, err)
	}

	// Keep the canonical source and remove one derived bucket. Identical time
	// and visibility must still expose a genuinely missed hourly delta.
	if _, err := pool.Exec(ctx, `DELETE FROM author_hourly_activity
		WHERE pubkey=$1 AND activity_date='2026-12-26'::date AND hour_of_day=0`, author); err != nil {
		t.Fatal(err)
	}
	compare("UTC", asOf, [3]int{1, 2, 2}, [3]int{2, 3, 3})
}
