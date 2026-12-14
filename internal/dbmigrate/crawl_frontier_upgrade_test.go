package dbmigrate_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCrawlFrontierUpgradeRollsBackOnLegacyReader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "crawl frontier upgrade"), "crawl_frontier_upgrade")
	if err := dbmigrate.MigrateMatching(ctx, pool, "169-fixture", func(name string) bool { return name < "000170_" }); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop) VALUES (repeat('a',64), 2)`); err != nil {
		t.Fatal(err)
	}
	reader, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(context.Background()) }()
	if _, err := reader.Exec(ctx, "SELECT hop FROM contact_list_crawl LIMIT 1"); err != nil {
		t.Fatal(err)
	}

	// The cursor ALTER precedes the locked queue ALTER. Neither the cursor
	// column nor its audit row may survive the failure.
	through170 := func(name string) bool { return name < "000171_" }
	var pgError *pgconn.PgError
	if err := dbmigrate.MigrateMatching(ctx, pool, "170-candidate", through170); !errors.As(err, &pgError) || pgError.Code != "55P03" {
		t.Fatalf("migration should fail against the reader lock, got %v", err)
	}
	readerErr := reader.Commit(ctx)
	if readerErr != nil {
		t.Fatal(readerErr)
	}
	var audit, cursorColumn bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT FROM schema_migrations_audit WHERE migration_id = 'migrations/000170_contact_crawl_frontier.sql'),
		       EXISTS (SELECT FROM information_schema.columns WHERE table_schema=current_schema()
		               AND table_name='contact_list_crawl_cursor' AND column_name='resident_count')
	`).Scan(&audit, &cursorColumn); err != nil || audit || cursorColumn {
		t.Fatalf("partial upgrade audit=%t cursorColumn=%t err=%v", audit, cursorColumn, err)
	}
	if err := dbmigrate.MigrateMatching(ctx, pool, "170-candidate", through170); err != nil {
		t.Fatal(err)
	}
	var hop, attempts int
	var fenced bool
	if err := pool.QueryRow(ctx, `UPDATE contact_list_crawl SET hop=1 WHERE pubkey=repeat('a',64)
		RETURNING hop, attempts, lease_token IS NOT NULL`).Scan(&hop, &attempts, &fenced); err != nil || hop != 1 || attempts != 0 || fenced {
		t.Fatalf("legacy row could not be updated after upgrade: hop=%d attempts=%d fenced=%t err=%v", hop, attempts, fenced, err)
	}
}
