package dbmigrate_test

import (
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
)

// TestPrepareProtectedRestoreRehearsalAt173 prepares the disposable CI
// service for the schema-bound historical recovery artifact.
func TestPrepareProtectedRestoreRehearsalAt173(t *testing.T) {
	if os.Getenv("RUN_DISPOSABLE_BOOTSTRAP_REHEARSAL") != "1" {
		t.Skip("run by the hosted protected restore rehearsal")
	}
	const fixtureURL = "postgres://nostrmash:nostrmash@localhost:5432/postgres?sslmode=disable"
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DATABASE_URL") != fixtureURL {
		t.Fatal("requires the dedicated disposable CI PostgreSQL service")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, fixtureURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := dbmigrate.MigrateMatching(ctx, pool, "protected-restore-173-fixture", func(name string) bool { return name < "000174_" }); err != nil {
		t.Fatal(err)
	}
}
