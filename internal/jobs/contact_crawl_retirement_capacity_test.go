package jobs_test

import (
	"errors"
	"testing"

	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestContactCrawlRetirementCapacitySerializesAndCountsSpent(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "retirement-capacity")
	if _, err := pool.Exec(ctx, `
		INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at,crawl_retire_spent_at,crawl_retire_attempts,crawl_retire_oversized)
		SELECT 'protected-'||n,1,100,now(),now(),1,true FROM generate_series(1,$1::integer) n`, jobs.ContactCrawlMaxRetirements-1); err != nil {
		t.Fatal(err)
	}
	one, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = one.Rollback(ctx) }()
	two, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = two.Rollback(ctx) }()
	if err := jobs.CheckContactCrawlRetirementCapacity(ctx, one); err != nil {
		t.Fatal(err)
	}
	if err := jobs.CheckContactCrawlRetirementCapacity(ctx, two); !errors.Is(err, jobs.ErrContactCrawlRetirementFull) {
		t.Fatalf("concurrent admission bypassed the cap fence: %v", err)
	}
	if _, err := one.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at)
		VALUES ('last',1,100,now())`); err != nil {
		t.Fatal(err)
	}
	if err := one.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := jobs.CheckContactCrawlRetirementCapacity(ctx, two); !errors.Is(err, jobs.ErrContactCrawlRetirementFull) {
		t.Fatalf("spent and oversized obligations did not block admission: %v", err)
	}
	if tag, err := two.Exec(ctx, "DELETE FROM replaceable_event_purge WHERE event_id='last'"); err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("unspent reservation erased: %v", err)
	}
	if _, err := two.Exec(ctx, "UPDATE replaceable_event_purge SET crawl_retire_spent_at=now(),crawl_retire_attempts=1 WHERE event_id='last'"); err != nil {
		t.Fatal(err)
	}
	if _, err := two.Exec(ctx, "DELETE FROM replaceable_event_purge WHERE event_id='last'"); err != nil {
		t.Fatal(err)
	}
	if err := jobs.CheckContactCrawlRetirementCapacity(ctx, two); err != nil {
		t.Fatalf("settlement failed to make space visible: %v", err)
	}
	if _, err := two.Exec(ctx, "UPDATE replaceable_event_purge SET crawl_retire_wal_bytes=1073741824 WHERE event_id='protected-1'"); err != nil {
		t.Fatal(err)
	}
	if err := jobs.CheckContactCrawlRetirementCapacity(ctx, two); !errors.Is(err, jobs.ErrContactCrawlRetirementFull) {
		t.Fatalf("byte cap ignored: %v", err)
	}
}
