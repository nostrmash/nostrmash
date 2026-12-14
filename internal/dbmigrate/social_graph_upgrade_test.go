package dbmigrate_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestSocialGraphUpgradeFromProductionSchema167(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "social graph upgrade"), "social_graph_upgrade")

	if err := dbmigrate.MigrateMatching(ctx, pool, "167-fixture", func(name string) bool {
		return name < "000168_"
	}); err != nil {
		t.Fatal(err)
	}
	exec := func(statement string) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ('legacy-list', repeat('a',64), 100, 3, '', '', '{"tags":[]}');
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey,
			source_event_id, contact_list_created_at, derivation_version)
		VALUES (repeat('b',64), repeat('a',64), 'legacy-list', 100, 1);
		INSERT INTO profile_public_stats (pubkey, follower_count, derivation_version)
		VALUES (repeat('b',64), 1, 1);
	`)

	oldWriter, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = oldWriter.Rollback(context.Background()) }()
	if _, err := oldWriter.Exec(ctx, "LOCK TABLE follower_edges IN ROW EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	var pgError *pgconn.PgError
	if err := dbmigrate.Migrate(ctx, pool, "candidate"); !errors.As(err, &pgError) || pgError.Code != "55P03" {
		t.Fatalf("migration should fail on the active old-writer lock within its budget, got %v", err)
	}
	var latest string
	if err := pool.QueryRow(ctx, "SELECT max(migration_id) FROM schema_migrations_audit").Scan(&latest); err != nil ||
		!strings.HasPrefix(latest, "migrations/000167_") {
		t.Fatalf("partially committed migration after lock exhaustion: %q, %v", latest, err)
	}
	if err := oldWriter.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrate.Migrate(ctx, pool, "candidate"); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrate.Migrate(ctx, pool, "candidate"); err != nil {
		t.Fatalf("migration retry failed: %v", err)
	}
	if pending, err := dbmigrate.Pending(ctx, pool); len(pending) > 0 || err != nil {
		t.Fatalf("pending migrations after retry: %v, %v", pending, err)
	}

	var phase string
	var legacyCount, certificates int
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT phase FROM qualified_audience_publication WHERE singleton),
		       (SELECT follower_count FROM profile_public_stats WHERE pubkey=repeat('b',64)),
		       (SELECT count(*) FROM observed_follower_certificates)
	`).Scan(&phase, &legacyCount, &certificates); err != nil || phase != "disabled" || legacyCount != 1 || certificates != 0 {
		t.Fatalf("unexpected upgraded state: phase=%q old=%d certificates=%d (%v)", phase, legacyCount, certificates, err)
	}

	// Simulate the old writable shape during a rolling upgrade. Both new
	// projections are inactive, so the legacy update remains compatible.
	exec(`
		DELETE FROM events WHERE id='legacy-list';
		UPDATE profile_public_stats SET follower_count=0 WHERE pubkey=repeat('b',64);
	`)
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM follower_edges").Scan(&legacyCount); err != nil || legacyCount != 0 {
		t.Fatalf("legacy cascade left follower edges: %d (%v)", legacyCount, err)
	}
}
