package store_test

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecyclePublicationReportsCommittedAndRemoteOnlyCases(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	trial := openLifecycleFixture(t, pool, nil, 1, "balanced", `,"acquisition":{"0":"current_state"}`, false)
	now := time.Now().UTC()
	publish := func(kind int, authored time.Time, content string) (string, store.CanonicalInsertResult, error) {
		t.Helper()
		id, raw := lifecycleSigned(t, kind, authored, content)
		parsed := nostr.ParseAndValidate(raw, nostr.Options{})
		if !parsed.Valid() {
			t.Fatalf("publication fixture invalid: %v", parsed.Err)
		}
		e := parsed.Event
		saved, err := trial.StorePublishedEvent(ctx, model.Event{ID: e.ID, Pubkey: e.Pubkey, CreatedAt: e.CreatedAt,
			Kind: e.Kind, Sig: e.Sig, Content: e.Content, RawJSON: parsed.RawJSON}, e.Tags, "wss://local.nostrmash", now)
		return id, saved, err
	}
	id, added, err := publish(1, now, "ordinary confirmed publication")
	if err != nil || !added.EventInserted {
		t.Fatalf("permitted signed publication: %+v %v", added, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", id)
	_, duplicate, err := publish(1, now, "ordinary confirmed publication")
	if err != nil || duplicate.EventInserted || duplicate.ReplyBlocked {
		t.Fatalf("exact committed duplicate: %+v %v", duplicate, err)
	}
	_, _, err = publish(0, now, `{"name":"new"}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []struct {
		kind int
		body string
	}{{0, `{"name":"obsolete"}`}, {1244, "census-only receipt"}} {
		id, denied, err := publish(fixture.kind, now.Add(-time.Hour), fixture.body)
		if !errors.Is(err, store.ErrLifecyclePublicationOutOfScope) || denied.EventInserted {
			t.Fatalf("an uncommitted revision was reported as stored: %+v %v", denied, err)
		}
		assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", id)
	}
}

func TestLifecycleCanonicalClaimUsesFunctionPrivilegeAlone(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	operator := pgx.Identifier{schema + "_writer"}.Sanitize()
	if _, err := pool.Exec(ctx, "CREATE ROLE "+operator+" NOLOGIN"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP OWNED BY "+operator+"; DROP ROLE "+operator); err != nil {
			t.Error(err)
		}
	})
	if _, err := pool.Exec(ctx, "GRANT USAGE ON SCHEMA "+pgx.Identifier{schema}.Sanitize()+" TO "+operator); err != nil {
		t.Fatal(err)
	}
	claim := func(granted bool) error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+operator); err != nil {
				return err
			}
			var generation int64
			if err := tx.QueryRow(ctx, "SELECT generation FROM lifecycle_claim_canonical_write()").Scan(&generation); err != nil {
				return err
			}
			if generation != 0 || !granted {
				t.Fatalf("unexpected canonical policy returned to the writer: %d", generation)
			}
			var update bool
			if err := tx.QueryRow(ctx, `SELECT has_table_privilege('lifecycle_policy_state','UPDATE')`).Scan(&update); err != nil {
				return err
			}
			if update {
				t.Fatal("claim required mutation authority on policy state")
			}
			return nil
		})
	}
	var denied *pgconn.PgError
	if err := claim(false); !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("unscoped role could claim an authority: %v", err)
	}
	if _, err := pool.Exec(ctx, "GRANT EXECUTE ON FUNCTION lifecycle_claim_canonical_write() TO "+operator); err != nil {
		t.Fatal(err)
	}
	if err := claim(true); err != nil {
		t.Fatal(err)
	}
}
