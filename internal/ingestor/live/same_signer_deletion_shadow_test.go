package live

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

// sameSignerReplyDeletionTarget screens the candidate without admitting it.
// Keep the first trial to one exact ordinary kind-1 reply. Address, mixed
// target and multi-target deletions keep the existing author gate.
func sameSignerReplyDeletionTarget(event *nostr.Event) string {
	if event == nil || event.Kind != 5 {
		return ""
	}
	var target string
	for _, tag := range event.Tags {
		if len(tag) == 0 {
			continue
		}
		switch tag[0] {
		case "a":
			return ""
		case "e":
			if target != "" || len(tag) < 2 || len(tag[1]) != 64 {
				return ""
			}
			raw, err := hex.DecodeString(tag[1])
			if err != nil || hex.EncodeToString(raw) != tag[1] {
				return ""
			}
			target = tag[1]
		}
	}
	return target
}

// All access paths are keyed by exact IDs. A match is evidence for an
// experiment. A real writer must recheck inside its committing transaction.
const sameSignerReplyDeletionProbe = `
SELECT EXISTS (
  SELECT FROM events e
  JOIN thread_edges t ON t.child_event_id = e.id
  JOIN events parent ON parent.id = t.parent_event_id
  WHERE e.id = $1 AND e.pubkey = $2 AND e.kind = 1
    AND e.created_at <= $3 AND NOT e.compact_reply AND NOT t.parent_missing
    AND parent.kind = 1
    AND NOT relay_intel_deleted(e.pubkey, e.kind, '', e.id, e.created_at)
)`

func TestSameSignerLinkedReplyAndDeletionGate(t *testing.T) {
	now := time.Now().Unix()
	parent := nostr.ParseAndValidate(signedEventPayload(t, 1, now-2, [][]string{}), nostr.Options{})
	priv, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	replyRaw := signedEventPayloadForKey(t, priv, 1, now-1, [][]string{{"e", parent.Event.ID, "", "reply"}})
	reply := nostr.ParseAndValidate(replyRaw, nostr.Options{})
	if !reply.Valid() {
		t.Fatal(reply.Err)
	}
	db := &fakeStore{}
	processor, err := NewProcessor(silentLogger(), db, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	processor.SetTrustGate(TrustGateModeTrustedOnly, &fakeTrustedAuthors{loaded: true},
		&fakeTargetChecker{exists: map[string]struct{}{parent.Event.ID: {}}})

	if err := processor.Handle(t.Context(), "wss://fixture.example", replyRaw); err != nil {
		t.Fatal(err)
	}
	if db.canonicalWrites != 1 || db.lastEvent.ID != reply.Event.ID {
		t.Fatal("signed untrusted reply to local parent was not retained")
	}
	deleteRaw := signedEventPayloadForKey(t, priv, 5, now, [][]string{{"e", reply.Event.ID}})
	deletion := nostr.ParseAndValidate(deleteRaw, nostr.Options{})
	if !deletion.Valid() || deletion.Event.Pubkey != reply.Event.Pubkey {
		t.Fatal("expected a signed same-author deletion")
	}
	if err := processor.Handle(t.Context(), "wss://fixture.example", deleteRaw); err != nil {
		t.Fatal(err)
	}
	if db.canonicalWrites != 1 || processor.Snapshot().Gated != 1 {
		t.Fatal("expected the current author gate to withhold the deletion")
	}
	if got := sameSignerReplyDeletionTarget(deletion.Event); got != reply.Event.ID {
		t.Fatalf("single exact-ID candidate returned %q", got)
	}
}

func TestSameSignerShadowRefusesMixedTargets(t *testing.T) {
	parent := nostr.ParseAndValidate(signedEventPayload(t, 1, time.Now().Unix(), [][]string{}), nostr.Options{})
	id := parent.Event.ID
	for _, tags := range [][][]string{
		{{"e", id}, {"e", id}},
		{{"a", "1:wrong:coordinate"}, {"e", id}},
		{{"e", "not-an-id"}},
		{{"e", id}, {"e"}},
		{{"a", "30023:wrong:edition"}},
	} {
		event := &nostr.Event{Kind: 5, Tags: tags}
		if got := sameSignerReplyDeletionTarget(event); got != "" {
			t.Fatalf("ambiguous request targets %q", got)
		}
	}
}

func previewSameSignerReplyDeletion(ctx context.Context, conn interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, verified *nostr.Event) (bool, error) {
	target := sameSignerReplyDeletionTarget(verified)
	if target == "" {
		return false, nil
	}
	var match bool
	err := conn.QueryRow(ctx, sameSignerReplyDeletionProbe, target, verified.Pubkey, verified.CreatedAt).Scan(&match)
	return match, err
}

func TestSameSignerReplyDeletionProbe(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "same signer reply deletion"), "deletion_shadow")
	derivationbootstrap.MustMigrate(t, ctx, pool, "deletion-shadow-fixture")
	db := store.NewPostgresStore(pool)
	projectors := derivation.NewHandlers(pool)
	add := func(raw []byte) *nostr.Event {
		t.Helper()
		value := nostr.ParseAndValidate(raw, nostr.Options{})
		if !value.Valid() {
			t.Fatal(value.Err)
		}
		e := value.Event
		err := db.InsertCanonicalEvent(ctx, model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind,
			CreatedAt: e.CreatedAt, Sig: e.Sig, Content: e.Content, RawJSON: value.RawJSON},
			e.Tags, "wss://fixture.example", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	now := time.Now().Unix()
	parent := add(signedEventPayload(t, 1, now-2, [][]string{}))
	priv, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	reply := add(signedEventPayloadForKey(t, priv, 1, now-1, [][]string{{"e", parent.ID, "", "reply"}}))
	if err := projectors.UpdateThreadProjection(ctx, reply.ID); err != nil {
		t.Fatal(err)
	}
	expected := nostr.ParseAndValidate(signedEventPayloadForKey(t, priv, 5, now, [][]string{{"e", reply.ID}}), nostr.Options{})
	if !expected.Valid() {
		t.Fatal(expected.Err)
	}

	for _, tc := range []struct {
		name   string
		change func(*nostr.Event)
		want   bool
	}{
		{"owned retained linked reply", func(*nostr.Event) {}, true},
		{"other signer", func(e *nostr.Event) { e.Pubkey = parent.Pubkey }, false},
		{"unlinked root", func(e *nostr.Event) { e.Tags = [][]string{{"e", parent.ID}}; e.Pubkey = parent.Pubkey }, false},
		{"stale creation time", func(e *nostr.Event) { e.CreatedAt = reply.CreatedAt - 1 }, false},
		{"missing target", func(e *nostr.Event) { e.Tags = [][]string{{"e", e.ID}} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := *expected.Event
			tc.change(&probe)
			if got, err := previewSameSignerReplyDeletion(ctx, pool, &probe); err != nil || got != tc.want {
				t.Fatalf("eligible=%t, want=%t, err=%v", got, tc.want, err)
			}
		})
	}

	// Read-only price after a warm probe. Fixture latency excludes the
	// production writer lease, signature work and derivative effects.
	started := time.Now()
	for i := 0; i < 200; i++ {
		if ok, err := previewSameSignerReplyDeletion(ctx, pool, expected.Event); !ok || err != nil {
			t.Fatalf("warm probe: %t %v", ok, err)
		}
	}
	t.Logf("200 warm probes in %s", time.Since(started))

	// Exercise the existing ledger in the fixture after an explicit insert.
	// The production and test processors both leave the new admission path unwired.
	deletion := add(expected.RawJSON)
	if err := projectors.ProjectDeletionEvents(ctx, deletion.ID); err != nil {
		t.Fatal(err)
	}
	if ok, err := previewSameSignerReplyDeletion(ctx, pool, expected.Event); err != nil || ok {
		t.Fatalf("already processed deletion remained eligible: %t %v", ok, err)
	}
}
