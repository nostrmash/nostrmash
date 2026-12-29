package derivation

import (
	"errors"
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestOldZeroHourPresenceCountsAgainstCrawlInputBudget(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "historical hour presence"), "hour_presence")
	if err := dbmigrate.Migrate(ctx, pool, "history-proof"); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Reversed effects can leave zero-valued hours. The legacy primary
	// key also distinguishes inconsistent weekday values for the same
	// calendar date and hour. Counting present hours needs both facts.
	if _, err := tx.Exec(ctx, `
		INSERT INTO author_hourly_activity(pubkey,activity_date,day_of_week,hour_of_day)
		VALUES ('author',date '2024-10-27',0,1),('author',date '2024-10-27',1,1),
		       ('author',date '2024-10-27',0,2),('unrelated',date '2024-10-27',0,1)
		ON CONFLICT DO NOTHING
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := checkContactCrawlProfileInput(ctx, tx, "author", "incoming", 2); !errors.Is(err, ErrContactCrawlHistoryBudget) {
		t.Fatalf("allowance below three historical inputs: %v", err)
	}
	if n, err := checkContactCrawlProfileInput(ctx, tx, "author", "incoming", 3); err != nil || n != 3 {
		t.Fatalf("exact allowance: counted %d, err=%v", n, err)
	}
}
