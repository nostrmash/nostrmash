package store_test

import (
	"errors"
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
