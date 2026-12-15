package dbmigrate_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/statdelta"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCompactClaimUpgradePreservesLegacyKeysAndResetsCursor(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "compact claim upgrade"), "compact_claims")
	if err := dbmigrate.MigrateMatching(ctx, pool, "before-compact-claims", func(name string) bool { return name < "000176_" }); err != nil {
		t.Fatal(err)
	}
	ids := []string{strings.Repeat("0", 64), strings.Repeat("a", 64), strings.Repeat("A", 64),
		strings.Repeat("x", 31), strings.Repeat("x", 32), "legacy-é", ""}
	appliedAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, id := range ids {
		if _, err := pool.Exec(ctx, `
			INSERT INTO applied_stat_deltas(event_id,projection,applied_at)
			VALUES ($1,'profile_public_stats',$2),($1,'legacy name',$2)
		`, id, appliedAt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE retention_scan_cursor SET last_id='old',last_subkey='legacy name' WHERE target='applied_stat_deltas'`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := dbmigrate.Migrate(ctx, pool, "compact-claims"); err != nil {
			t.Fatal(err)
		}
	}
	var cursor, subkey string
	if err := pool.QueryRow(ctx, `SELECT last_id,last_subkey FROM retention_scan_cursor WHERE target='applied_stat_deltas'`).Scan(&cursor, &subkey); err != nil {
		t.Fatal(err)
	}
	if cursor != "" || subkey != "" {
		t.Fatal("text cursor survived the change in key ordering")
	}
	rows, err := pool.Query(ctx, `SELECT event_id, projection, applied_at, octet_length(stat_delta_event_key(event_id)) FROM applied_stat_deltas`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var found []string
	for rows.Next() {
		var id, projection string
		var storedAt time.Time
		var bytes int
		if err := rows.Scan(&id, &projection, &storedAt, &bytes); err != nil {
			t.Fatal(err)
		}
		if !appliedAt.Equal(storedAt) || ((bytes == 32) != (id == ids[0] || id == ids[1])) {
			t.Fatalf("changed timestamp or key encoding for fixture ID %q", id)
		}
		found = append(found, id+":"+projection)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var expected []string
	for _, id := range ids {
		expected = append(expected, id+":legacy name", id+":profile_public_stats")
	}
	slices.Sort(expected)
	slices.Sort(found)
	if !slices.Equal(found, expected) {
		t.Fatalf("changed populated ledger: found %v, want %v", found, expected)
	}
}

func TestCompactClaimHotKeyEncodingMatchesMigration(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "compact claim bindings"), "claim_bindings")
	if err := dbmigrate.Migrate(ctx, pool, "claim-bindings"); err != nil {
		t.Fatal(err)
	}
	for _, eventID := range []string{"", "old-event", "Ü", strings.Repeat("x", 32), strings.Repeat("A", 64), strings.Repeat("f", 64)} {
		var same bool
		if err := pool.QueryRow(ctx, "SELECT stat_delta_event_key($1)=$2", eventID, statdelta.EncodeEventKey(eventID)).Scan(&same); err != nil || !same {
			t.Fatalf("bound event encoding differs for %q: %v", eventID, err)
		}
	}
	rows, err := pool.Query(ctx, "SELECT name, code FROM stat_delta_projection_codes WHERE code < 1000")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var bindings int
	for rows.Next() {
		var name string
		var code int16
		if err := rows.Scan(&name, &code); err != nil {
			t.Fatal(err)
		}
		if bound, ok := statdelta.ProjectionCode(name); !ok || bound != code {
			t.Fatalf("application registry disagrees with migration for %q: got %d,%v want %d", name, bound, ok, code)
		}
		bindings++
	}
	if err := rows.Err(); err != nil || bindings != 21 {
		t.Fatalf("migration bindings count=%d err=%v", bindings, err)
	}
}
