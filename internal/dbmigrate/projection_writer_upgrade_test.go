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

func TestObservationIntegrityMigrationRollsBackOnLegacyReader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "observation integrity upgrade"), "observation_upgrade")
	if err := dbmigrate.MigrateMatching(ctx, pool, "167-fixture", func(name string) bool {
		return name < "000168_"
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO pending_profile_stats_recomputes (pubkey) VALUES ('legacy-pending')"); err != nil {
		t.Fatal(err)
	}
	reader, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(context.Background()) }()
	if _, err := reader.Exec(ctx, "SELECT marked_at FROM pending_profile_stats_recomputes WHERE pubkey='legacy-pending'"); err != nil {
		t.Fatal(err)
	}

	var pgError *pgconn.PgError
	if err := dbmigrate.Migrate(ctx, pool, "candidate"); !errors.As(err, &pgError) || pgError.Code != "55P03" {
		t.Fatalf("migration should fail against the reader lock, got %v", err)
	}
	if err := reader.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var migration string
	var firstColumnLeaked bool
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT max(migration_id) FROM schema_migrations_audit),
		       EXISTS (SELECT FROM information_schema.columns WHERE table_schema=current_schema()
		               AND table_name='follower_gain_events' AND column_name='source_event_id')
	`).Scan(&migration, &firstColumnLeaked); err != nil ||
		!strings.HasPrefix(migration, "migrations/000167_") || firstColumnLeaked {
		t.Fatalf("partial migration exposed: %s source column=%t err=%v", migration, firstColumnLeaked, err)
	}

	if err := dbmigrate.Migrate(ctx, pool, "candidate"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_gain_events (followed_pubkey, follower_pubkey, gained_at)
		VALUES ('legacy-target','legacy-source',100)
	`); err != nil {
		t.Fatalf("legacy writer became incompatible: %v", err)
	}
	var provenance *string
	var requiresStats bool
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT source_event_id FROM follower_gain_events WHERE followed_pubkey='legacy-target'),
		       (SELECT requires_public_stats FROM pending_profile_stats_recomputes WHERE pubkey='legacy-pending')
	`).Scan(&provenance, &requiresStats); err != nil || provenance != nil || requiresStats {
		t.Fatalf("legacy row defaults changed: provenance=%v requires_stats=%t err=%v", provenance, requiresStats, err)
	}
}
