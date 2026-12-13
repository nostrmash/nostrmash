package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
)

func TestSocialGraphMigrationsAbortOnTableContention(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	err := dbmigrate.MigrateMatching(ctx, pool, "pre-social-graph", func(name string) bool {
		return strings.Compare(name, "000168") < 0
	})
	if err != nil {
		t.Fatal(err)
	}
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }()
	if _, err := lock.Exec(ctx, "LOCK TABLE trust_graph_snapshot IN ACCESS SHARE MODE"); err != nil {
		t.Fatal(err)
	}

	// 168 and 170 run before the conflicting ALTER in 171. The lock
	// timeout should abort the entire startup transaction.
	started := time.Now()
	err = Migrate(ctx, pool, "social-graph-lock-test")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" ||
		!strings.Contains(err.Error(), "000171_trust_genuine_reachability.sql") {
		t.Fatalf("expected the trust graph lock to abort later migration, got %v", err)
	}
	t.Logf("contended upgrade returned after %s", time.Since(started))
	var applied int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM schema_migrations_audit
		WHERE migration_id >= 'migrations/000168'
	`).Scan(&applied); err != nil || applied != 0 {
		t.Fatalf("startup recorded partial DDL, applied=%d err=%v", applied, err)
	}
	var columns int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.columns
		WHERE table_schema=current_schema()
			AND ((table_name='follower_gain_events' AND column_name='source_event_id')
				OR (table_name='contact_list_crawl' AND column_name='expansion_done'))
	`).Scan(&columns); err != nil || columns != 0 {
		t.Fatalf("startup left partially migrated relations, columns=%d err=%v", columns, err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool, "social-graph-lock-test"); err != nil {
		t.Fatalf("uncontended retry: %v", err)
	}
}
