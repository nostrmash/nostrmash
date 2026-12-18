package live

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestCachedDuplicateCannotAdvanceFromDifferentTimestamp(t *testing.T) {
	store := &fakeStore{}
	p, err := NewProcessor(silentLogger(), store, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	p.SetDedupCache(16)
	checkpoints := &checkpointRecorder{}
	p.SetCheckpointWriter(checkpoints)
	if err := p.Handle(t.Context(), "wss://relay.one", []byte(validEventFixture)); err != nil {
		t.Fatal(err)
	}
	var replay map[string]any
	if err := json.Unmarshal([]byte(validEventFixture), &replay); err != nil {
		t.Fatal(err)
	}
	replay["created_at"] = checkpoints.maxCreatedAt + 1
	payload, err := json.Marshal(replay)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Handle(t.Context(), "wss://relay.two", payload); err != nil {
		t.Fatal(err)
	}
	if checkpoints.calls != 1 || len(store.provenanceWrites) != 0 || len(store.invalidWrites) != 1 {
		t.Fatalf("mismatched payload reached cached path: checkpoints=%d sightings=%d invalid=%d",
			checkpoints.calls, len(store.provenanceWrites), len(store.invalidWrites))
	}
}

type duplicateStore struct {
	fakeStore
	err error
}

func (s *duplicateStore) InsertEventRelayProvenance(context.Context, string, string, time.Time, string) error {
	return s.err
}

func TestCachedDuplicateRevalidatesOnMissingSourceAndPolicyChange(t *testing.T) {
	for _, stale := range []error{store.ErrCachedSourceMissing, store.ErrRecheckReplyPolicy} {
		t.Run(stale.Error(), func(t *testing.T) {
			db := &duplicateStore{err: stale}
			p, err := NewProcessor(silentLogger(), db, nostr.Options{})
			if err != nil {
				t.Fatal(err)
			}
			p.SetDedupCache(16)
			for i := 0; i < 2; i++ {
				if err := p.Handle(t.Context(), "wss://relay.one", []byte(validEventFixture)); err != nil {
					t.Fatal(err)
				}
			}
			if db.canonicalWrites != 2 || len(db.invalidWrites) != 0 {
				t.Fatalf("expected a signed canonical retry, got writes=%d invalid=%d", db.canonicalWrites, len(db.invalidWrites))
			}
		})
	}
}
