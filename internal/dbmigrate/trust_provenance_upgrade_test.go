package dbmigrate_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestGenuineReachabilityUpgradeKeepsLegacyAdmission(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "genuine reachability upgrade"), "genuine_upgrade")
	if err := dbmigrate.MigrateMatching(ctx, pool, "170", func(name string) bool { return name < "000171_" }); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO trust_graph_snapshot(pubkey,min_hops) VALUES ('legacy',1)"); err != nil {
		t.Fatal(err)
	}
	reader, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Rollback(ctx) })
	if _, err := reader.Exec(ctx, "SELECT min_hops FROM trust_graph_snapshot WHERE pubkey='legacy'"); err != nil {
		t.Fatal(err)
	}
	through171 := func(name string) bool { return name < "000172_" }
	var locked *pgconn.PgError
	if err := dbmigrate.MigrateMatching(ctx, pool, "171", through171); !errors.As(err, &locked) || locked.Code != "55P03" {
		t.Fatalf("expected bounded lock refusal, got %v", err)
	}
	if err := reader.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err := dbmigrate.Pending(ctx, pool)
	if err != nil || len(pending) == 0 || pending[0] != "000171_trust_genuine_reachability.sql" {
		t.Fatalf("failed migration left unexpected audit state: %v, %v", pending, err)
	}
	if err := dbmigrate.MigrateMatching(ctx, pool, "171", through171); err != nil {
		t.Fatal(err)
	}
	var minHops int
	var genuine *int
	if err := pool.QueryRow(ctx, "SELECT min_hops,genuine_min_hops FROM trust_graph_snapshot WHERE pubkey='legacy'").Scan(&minHops, &genuine); err != nil || minHops != 1 || genuine != nil {
		t.Fatalf("legacy admission=%d genuine=%v err=%v", minHops, genuine, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO trust_graph_snapshot(pubkey,min_hops) VALUES ('old-writer',2)"); err != nil {
		t.Fatalf("old snapshot insert incompatible: %v", err)
	}
}
