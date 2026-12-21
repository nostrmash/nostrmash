package store_test

import (
	"errors"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecycleServingHydrationUsesCurrentPolicyAndSignedDeletionEvidence(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	s := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	policy := lifecycleFixturePolicy(t, 1, "balanced", `,"acquisition":{"0":"current_state"}`)
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		ALTER TABLE events ENABLE TRIGGER lifecycle_write_barrier;
		ALTER TABLE event_relays ENABLE TRIGGER lifecycle_write_barrier;`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2,canonical_closed_before=$3
		WHERE singleton`, policy.Generation, policy.Digest, now.Add(-time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
	type writer func(model.Event, [][]string) (store.CanonicalInsertResult, error)
	profile := func(event model.Event, tags [][]string) (store.CanonicalInsertResult, error) {
		return s.InsertGuardedProfile(ctx, event, tags, "wss://relay.example.com", now)
	}
	note := func(event model.Event, tags [][]string) (store.CanonicalInsertResult, error) {
		return s.InsertGuardedNote(ctx, event, tags, "wss://relay.example.com", now)
	}
	publish := func(event model.Event, tags [][]string) (store.CanonicalInsertResult, error) {
		return s.StorePublishedEvent(ctx, event, tags, "wss://local.nostrmash", now)
	}
	apply := func(raw []byte, write writer, want error) {
		t.Helper()
		signed := nostr.ParseAndValidate(raw, nostr.Options{})
		if !signed.Valid() {
			t.Fatalf("bad signed fixture: %v", signed.Err)
		}
		e := signed.Event
		got, err := write(model.Event{ID: e.ID, Pubkey: e.Pubkey, CreatedAt: e.CreatedAt, Kind: e.Kind,
			Sig: e.Sig, Content: e.Content, RawJSON: signed.RawJSON}, e.Tags)
		if !errors.Is(err, want) || got.EventInserted != (want == nil) {
			t.Fatalf("kind %d: stored=%t, want %v: %v", e.Kind, got.EventInserted, want, err)
		}
		if want != nil {
			assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", e.ID)
		}
	}
	_, newer := lifecycleSigned(t, 0, now, `{"name":"new profile"}`)
	_, older := lifecycleSigned(t, 0, now.Add(-time.Minute), `{"name":"obsolete profile"}`)
	apply(newer, profile, nil)
	apply(older, profile, readmodel.ErrEventWithheld)
	id, closed := lifecycleSigned(t, 1, now.Add(-2*time.Hour), "verified lookup behind the canonical frontier")
	apply(closed, note, readmodel.ErrLookupOutsideRetention)
	_, deletion := lifecycleSigned(t, 5, now, "deletion", []string{"e", id})
	apply(deletion, publish, nil)
	apply(closed, note, readmodel.ErrEventWithheld)
}
