package meili

import (
	"errors"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCleanupOncePerIndexGeneration(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "meili cleanup"), "generation")
	if err := dbmigrate.MigrateMatching(ctx, pool, "test", func(n string) bool { return n == "000159_worker_maintenance.sql" }); err != nil {
		t.Fatal(err)
	}
	created := time.Now().UTC().Truncate(time.Microsecond)
	generation := func() (time.Time, error) { return created, nil }
	calls := 0
	sweep := func(work func() error) (bool, error) {
		session, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Release()
		return cleanIndexGeneration(ctx, session.Conn(), "profiles", generation, func() error { calls++; return work() })
	}
	ok := func() error { return nil }
	failed := errors.New("task failed")
	if ran, err := sweep(func() error { return failed }); !ran || !errors.Is(err, failed) {
		t.Fatalf("failure ran=%v error=%v", ran, err)
	}
	if ran, err := sweep(ok); !ran || err != nil {
		t.Fatalf("retry ran=%v error=%v", ran, err)
	}
	if ran, err := sweep(ok); ran || err != nil {
		t.Fatalf("restart ran=%v error=%v", ran, err)
	}
	created = created.Add(time.Second)
	if ran, err := sweep(func() error { created = created.Add(time.Second); return nil }); !ran || err == nil {
		t.Fatalf("concurrent recreation ran=%v error=%v", ran, err)
	}
	if ran, err := sweep(ok); !ran || err != nil || calls != 4 {
		t.Fatalf("recreated index ran=%v calls=%d error=%v", ran, calls, err)
	}
}
