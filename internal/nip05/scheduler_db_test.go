package nip05

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestStaleNIP05CheckCannotVerifyReplacementClaim(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "NIP-05 result fencing"), "nip05fence")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	const pubkey = "fixture-author"
	if err := SchedulePending(ctx, pool, pubkey, "old@fixture.invalid"); err != nil {
		t.Fatal(err)
	}
	old, err := claimDue(ctx, pool, 1)
	if err != nil || len(old) != 1 {
		t.Fatalf("claim original: %+v, %v", old, err)
	}
	if err := SchedulePending(ctx, pool, pubkey, "new@fixture.invalid"); err != nil {
		t.Fatal(err)
	}
	if err := storeResult(ctx, pool, old[0], Result{Status: StatusVerified}, time.Hour); err != nil {
		t.Fatal(err)
	}
	var identifier, state string
	if err := pool.QueryRow(ctx, "SELECT nip05, status FROM nip05_verifications WHERE pubkey=$1", pubkey).Scan(&identifier, &state); err != nil {
		t.Fatal(err)
	}
	if identifier != "new@fixture.invalid" || state != "pending" {
		t.Fatalf("unrelated result set %q to %q", identifier, state)
	}
	replacement, err := claimDue(ctx, pool, 1)
	if err != nil || len(replacement) != 1 {
		t.Fatalf("claim replacement: %+v, %v", replacement, err)
	}
	if err := storeResult(ctx, pool, replacement[0], Result{Status: StatusVerified}, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT status FROM nip05_verifications WHERE pubkey=$1", pubkey).Scan(&state); err != nil || state != "verified" {
		t.Fatalf("matching result was lost: %q, %v", state, err)
	}
}
