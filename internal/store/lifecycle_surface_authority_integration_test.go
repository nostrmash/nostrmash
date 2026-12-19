package store_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecycleServingSurfaceJobsAndRepairFollowActiveAuthority(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	s := store.NewPostgresStore(pool)
	h := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{SurfaceAuthority: s})
	now := time.Now().UTC()
	insert := func(raw []byte) {
		t.Helper()
		parsed := nostr.ParseAndValidate(raw, nostr.Options{})
		if !parsed.Valid() {
			t.Fatalf("invalid surface fixture: %v", parsed.Err)
		}
		e := parsed.Event
		if err := s.InsertCanonicalEvent(ctx, model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind,
			CreatedAt: e.CreatedAt, Sig: e.Sig, Content: e.Content, RawJSON: parsed.RawJSON},
			e.Tags, "wss://relay.example.com", now); err != nil {
			t.Fatal(err)
		}
	}
	legacy, legacyPoll := lifecycleSigned(t, 1068, now, "legacy poll", []string{"option", "one"})
	poll, retainedPoll := lifecycleSigned(t, 1068, now, "retain this poll", []string{"option", "one"})
	group, retainedGroup := lifecycleSigned(t, 9, now, "group message", []string{"h", "test"})
	insert(legacyPoll)
	insert(retainedPoll)
	insert(retainedGroup)
	if err := h.ProjectSurfaces(ctx, legacy); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only"); err != nil {
		t.Fatal(err)
	}
	activate := func(policy lifecycle.Effective) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`,
			policy.Generation, policy.Digest); err != nil {
			t.Fatal(err)
		}
	}
	off := lifecycleFixturePolicy(t, 1, "balanced", `,"features":{"primal_compatibility":false,"polls_and_goals":false}`)
	on := lifecycleFixturePolicy(t, 2, "balanced", "")
	// Stage both manifests under Legacy. This test simulates the activation
	// cut in a disposable database without changing the serving startup hold.
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, off, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, on, store.LifecycleProposalRef{Generation: off.Generation, Digest: off.Digest}); err != nil {
		t.Fatal(err)
	}
	activate(off)
	for _, id := range []string{poll, group} {
		if err := derivation.ProcessJob(ctx, h, derivation.Job{JobType: derivation.JobTypeDeriveEventBundle,
			Payload: json.RawMessage(fmt.Sprintf(`{"event_id":%q}`, id))}); err != nil {
			t.Fatal(err)
		}
	}
	repairLifecycleSurface(t, h, poll)
	repairLifecycleSurface(t, h, legacy)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM polls WHERE event_id=$1", poll)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", poll)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM polls WHERE event_id=$1", legacy)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM group_messages WHERE event_id=$1", group)
	activate(on)
	repairLifecycleSurface(t, h, poll)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM polls WHERE event_id=$1", poll)
}
