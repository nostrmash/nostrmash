package maintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestDueTimeSurvivesRestartAndRetries(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "maintenance"), "schedule")
	if err := dbmigrate.MigrateMatching(ctx, pool, "test", func(n string) bool { return n == "000159_worker_maintenance.sql" }); err != nil {
		t.Fatal(err)
	}
	const interval = time.Hour
	const job = "test"
	unexpected := func(context.Context) error { t.Fatal("unexpected work"); return nil }
	if delay, err := runDue(ctx, pool, job, interval, unexpected); err != nil || delay <= 59*time.Minute {
		t.Fatalf("initial delay %s, error %v", delay, err)
	}
	// Each runDue opens a new session, as a replacement worker would.
	if _, err := pool.Exec(ctx, `UPDATE worker_maintenance_schedule SET next_due_at=clock_timestamp()+interval '10 seconds' WHERE target=$1`, job); err != nil {
		t.Fatal(err)
	}
	if delay, err := runDue(ctx, pool, job, interval, unexpected); err != nil || delay <= 0 || delay > 10*time.Second {
		t.Fatalf("restart delay %s, error %v", delay, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE worker_maintenance_schedule SET next_due_at=clock_timestamp()-interval '1 second' WHERE target=$1`, job); err != nil {
		t.Fatal(err)
	}
	retryErr := errors.New("interrupted")
	if _, err := runDue(ctx, pool, job, interval, func(context.Context) error { return retryErr }); !errors.Is(err, retryErr) {
		t.Fatalf("lost failure: %v", err)
	}
	ran := 0
	_, err := runDue(ctx, pool, job, interval, func(ctx context.Context) error {
		ran++
		// A competing worker must leave this cycle to the lock holder.
		_, err := runDue(ctx, pool, job, interval, unexpected)
		return err
	})
	if err != nil || ran != 1 {
		t.Fatalf("work ran %d times, error %v", ran, err)
	}
	if delay, err := runDue(ctx, pool, job, interval, unexpected); err != nil || delay <= 59*time.Minute {
		t.Fatalf("completed cycle delay %s, error %v", delay, err)
	}
}

func TestFailureDelayBacksOffToTheCap(t *testing.T) {
	for _, tc := range []struct {
		interval time.Duration
		failures int
		want     time.Duration
	}{
		{6 * time.Hour, 1, time.Minute},
		{6 * time.Hour, 2, 2 * time.Minute},
		{6 * time.Hour, 5, 16 * time.Minute},
		{6 * time.Hour, 7, time.Hour},
		{6 * time.Hour, 500, time.Hour},
		{10 * time.Minute, 4, 8 * time.Minute},
		{10 * time.Minute, 5, 10 * time.Minute},
		{30 * time.Second, 1, 30 * time.Second},
		{30 * time.Second, 9, 30 * time.Second},
	} {
		if got := failureDelay(tc.interval, tc.failures); got != tc.want {
			t.Errorf("failureDelay(%s, %d) = %s, want %s", tc.interval, tc.failures, got, tc.want)
		}
	}
}
