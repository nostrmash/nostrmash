package derivation_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestProfileFieldsNIP05DirtyFailureRollsBack(t *testing.T) {
	pool, _, handlers, ctx := setupMeiliSweeperTest(t)
	s := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	author := strings.Repeat("12", 32)
	first := newEventForTest("old-fields", author, now.Unix()-2, 0, nil,
		`{"name":"old","nip05":"old@fixture.invalid"}`, now)
	current := newEventForTest("current-fields", author, now.Unix()-1, 0, nil,
		`{"name":"current","nip05":"new@fixture.invalid"}`, now)
	if err := insertEvents(t, ctx, s, first); err != nil {
		t.Fatal(err)
	}
	for _, project := range []func() error{
		func() error { return handlers.ProjectProfilesLatest(ctx, first.ID) },
		func() error { return handlers.ProjectProfileFields(ctx, first.ID) },
	} {
		if err := project(); err != nil {
			t.Fatal(err)
		}
	}
	if err := insertEvents(t, ctx, s, current); err != nil {
		t.Fatal(err)
	}
	if err := handlers.ProjectProfilesLatest(ctx, current.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		DELETE FROM pending_meilisearch_syncs;
		ALTER TABLE pending_meilisearch_syncs ADD CONSTRAINT fixture_reject_search CHECK (kind <> 0)`); err != nil {
		t.Fatal(err)
	}
	assertState := func(wantName, wantIdentifier string, wantPending int) {
		t.Helper()
		var name, identifier string
		var pending int
		err := pool.QueryRow(ctx, `SELECT f.name, v.nip05,
			(SELECT count(*) FROM pending_meilisearch_syncs WHERE event_id=$2)
			FROM profile_fields f JOIN nip05_verifications v USING (pubkey) WHERE f.pubkey=$1`,
			author, current.ID).Scan(&name, &identifier, &pending)
		if err != nil || name != wantName || identifier != wantIdentifier || pending != wantPending {
			t.Fatalf("profile fields=%q, nip05=%q, queued=%d, err=%v; want %q, %q, %d",
				name, identifier, pending, err, wantName, wantIdentifier, wantPending)
		}
	}
	var pgErr *pgconn.PgError
	if err := handlers.ProjectProfileFields(ctx, current.ID); !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("failed dirty mark should abort the projector, got %v", err)
	}
	assertState("old", "old@fixture.invalid", 0)
	if _, err := pool.Exec(ctx, "ALTER TABLE pending_meilisearch_syncs DROP CONSTRAINT fixture_reject_search"); err != nil {
		t.Fatal(err)
	}
	if err := handlers.ProjectProfileFields(ctx, current.ID); err != nil {
		t.Fatal(err)
	}
	assertState("current", "new@fixture.invalid", 1)
}
