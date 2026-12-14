package dbmigrate_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestObservedCertificateUpgradeRetriesWithoutPartialSchema(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "observed certificate upgrade"), "certificate_upgrade")
	if err := dbmigrate.MigrateMatching(ctx, pool, "171", func(name string) bool { return name < "000172_" }); err != nil {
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
	through172 := func(name string) bool { return name < "000173_" }
	var locked *pgconn.PgError
	if err := dbmigrate.MigrateMatching(ctx, pool, "172", through172); !errors.As(err, &locked) || locked.Code != "55P03" {
		t.Fatalf("expected bounded lock refusal, got %v", err)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err := dbmigrate.Pending(ctx, pool)
	if err != nil || len(pending) == 0 || pending[0] != "000172_observed_follower_certificates.sql" {
		t.Fatalf("failed migration left unexpected audit state: %v, %v", pending, err)
	}
	var installed bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('observed_follower_certificates') IS NOT NULL").Scan(&installed); err != nil || installed {
		t.Fatalf("failed migration left certificate storage: %v, %v", installed, err)
	}
	if err := dbmigrate.MigrateMatching(ctx, pool, "172", through172); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT to_regclass('observed_follower_certificates') IS NOT NULL").Scan(&installed); err != nil || !installed {
		t.Fatalf("retry did not install certificate storage: %v, %v", installed, err)
	}
}
