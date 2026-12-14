package dbmigrate_test

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestQualifiedPublicationUpgradeRetriesWithoutPartialSchema(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "qualification publication upgrade"), "qualification_upgrade")
	if err := dbmigrate.MigrateMatching(ctx, pool, "172", func(name string) bool { return name < "000173_" }); err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Rollback(ctx) })
	if _, err := writer.Exec(ctx, "LOCK TABLE follower_edges IN ROW EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	through173 := func(name string) bool { return name < "000174_" }
	var locked *pgconn.PgError
	if err := dbmigrate.MigrateMatching(ctx, pool, "173", through173); !errors.As(err, &locked) || locked.Code != "55P03" {
		t.Fatalf("expected bounded lock refusal, got %v", err)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err := dbmigrate.Pending(ctx, pool)
	if err != nil || len(pending) == 0 || pending[0] != "000173_qualified_audience_publication.sql" {
		t.Fatalf("failed migration left unexpected audit state: %v, %v", pending, err)
	}
	var installed bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('qualified_audience_publication') IS NOT NULL").Scan(&installed); err != nil || installed {
		t.Fatalf("failed migration left qualification storage: %v, %v", installed, err)
	}
	if err := dbmigrate.MigrateMatching(ctx, pool, "173", through173); err != nil {
		t.Fatal(err)
	}
	var phase string
	if err := pool.QueryRow(ctx, "SELECT phase FROM qualified_audience_publication WHERE singleton").Scan(&phase); err != nil || phase != "disabled" {
		t.Fatalf("retry did not install disabled qualification storage: %q, %v", phase, err)
	}
}

func TestQualificationPauseFencesActivePublisherAndKeepsEvidence(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "qualification pause"), "qualification_pause")
	if err := dbmigrate.MigrateMatching(ctx, pool, "173", func(name string) bool { return name < "000174_" }); err != nil {
		t.Fatal(err)
	}
	script, err := os.ReadFile("../../scripts/ops/qualified-audience-pause.sql")
	if err != nil {
		t.Fatal(err)
	}
	_, sql, ok := strings.Cut(string(script), "\n") // Strip psql's ON_ERROR_STOP directive.
	if !ok {
		t.Fatal("invalid pause script")
	}
	if _, err := pool.Exec(ctx, `UPDATE qualified_audience_publication
		SET generation=4, phase='ready', expires_at=now()+interval '1 hour', published_at=now()`); err != nil {
		t.Fatal(err)
	}
	publisher, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Rollback(ctx) }()
	if _, err := publisher.Exec(ctx, "SELECT pg_advisory_xact_lock(15704, 1)"); err != nil {
		t.Fatal(err)
	}
	operator, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer operator.Release()
	var locked *pgconn.PgError
	if _, err := operator.Exec(ctx, sql); !errors.As(err, &locked) || locked.Code != "55P03" {
		t.Fatalf("pause must refuse active publisher: %v", err)
	}
	if _, err := operator.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := operator.Exec(ctx, sql); err != nil {
		t.Fatal(err)
	}
	var generation int
	var phase string
	var invalidated, withheld bool
	if err := operator.QueryRow(ctx, `SELECT generation,phase,invalidated,published_at IS NULL
		FROM qualified_audience_publication WHERE singleton`).Scan(&generation, &phase, &invalidated, &withheld); err != nil ||
		generation != 4 || phase != "disabled" || !invalidated || !withheld {
		t.Fatalf("unexpected paused generation: %d %q %v %v %v", generation, phase, invalidated, withheld, err)
	}
}
