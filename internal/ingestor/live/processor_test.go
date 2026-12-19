package live

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestProcessorHandle_ValidDuplicateInvalidCounters(t *testing.T) {
	t.Parallel()

	fake := &fakeStore{
		canonicalOutcomes: []bool{true, false},
	}
	processor, err := NewProcessor(silentLogger(), fake, nostr.Options{})
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}

	if err := processor.Handle(context.Background(), "wss://relay.one", []byte(validEventFixture)); err != nil {
		t.Fatalf("valid event handle: %v", err)
	}
	if err := processor.Handle(context.Background(), "wss://relay.one", []byte(validEventFixture)); err != nil {
		t.Fatalf("duplicate event handle: %v", err)
	}
	if err := processor.Handle(context.Background(), "wss://relay.one", []byte(`{"not":"nostr"}`)); err != nil {
		t.Fatalf("invalid event handle: %v", err)
	}

	counters := processor.Snapshot()
	if counters.Valid != 1 || counters.Duplicate != 1 || counters.Invalid != 1 {
		t.Fatalf("unexpected counters: %+v", counters)
	}
	if len(fake.invalidWrites) != 1 {
		t.Fatalf("expected one invalid write, got %d", len(fake.invalidWrites))
	}
	if fake.invalidWrites[0].ErrorCode == "" {
		t.Fatal("invalid write should include an error code")
	}
}

func TestProcessorHandle_OverlapReplayDuplicateCheckpointSafety(t *testing.T) {
	t.Parallel()

	store := &replaySafeStore{seenIDs: map[string]struct{}{}}
	checkpoints := &checkpointRecorder{}
	processor, err := NewProcessor(silentLogger(), store, nostr.Options{})
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	processor.SetCheckpointWriter(checkpoints)

	if err := processor.Handle(context.Background(), "wss://relay.one", []byte(validEventFixture)); err != nil {
		t.Fatalf("first event handle: %v", err)
	}
	if err := processor.Handle(context.Background(), "wss://relay.one", []byte(validEventFixture)); err != nil {
		t.Fatalf("duplicate event handle: %v", err)
	}

	if store.insertedCount != 1 {
		t.Fatalf("expected one inserted canonical row, got %d", store.insertedCount)
	}
	if store.totalWrites != 2 {
		t.Fatalf("expected two processed events, got %d", store.totalWrites)
	}
	if checkpoints.calls != 2 {
		t.Fatalf("expected two checkpoint writes, got %d", checkpoints.calls)
	}
	if checkpoints.maxCreatedAt != 1700000000 {
		t.Fatalf("unexpected checkpoint max created_at: got %d", checkpoints.maxCreatedAt)
	}
}

func TestRequestedProfileObservation(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{canonicalOutcomes: []bool{true, false}}
	processor, err := NewProcessor(silentLogger(), fake, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	checkpoints := &checkpointRecorder{}
	processor.SetCheckpointWriter(checkpoints)
	const createdAt int64 = 1700000100
	payload := signedEventPayload(t, 0, createdAt, [][]string{})
	event := nostr.ParseAndValidate(payload, nostr.Options{})
	if !event.Valid() {
		t.Fatalf("invalid fixture: %v", event.Err)
	}
	received := time.Now().Add(-time.Second)
	earlier := received.Add(-time.Hour)
	if err := processor.HandleProfileObservation(t.Context(), "wss://relay.one", payload, received, event.Event.Pubkey, "other-event", createdAt); err == nil {
		t.Fatal("wrong signed event ID was accepted")
	}
	if fake.canonicalWrites != 0 || len(fake.invalidWrites) != 0 || checkpoints.calls != 0 {
		t.Fatal("mismatched lookup changed durable state")
	}
	for i, observedAt := range []time.Time{received, earlier} {
		if err := processor.HandleProfileObservation(t.Context(), "wss://relay.one", payload, observedAt, event.Event.Pubkey, event.Event.ID, createdAt); err != nil {
			t.Fatal(err)
		}
		if fake.canonicalWrites != i+1 || fake.lastRelay != "wss://relay.one" || !fake.lastSeenAt.Equal(observedAt) ||
			!bytes.Equal(fake.lastEvent.RawJSON, event.RawJSON) || fake.lastEvent.Sig != event.Event.Sig {
			t.Fatal("original signature, provenance, or earlier receipt did not reach canonical admission")
		}
	}
	if len(fake.provenanceWrites) != 0 || checkpoints.calls != 0 {
		t.Fatal("lookup replay used the live duplicate shortcut or advanced subscription coverage")
	}
}

func TestRequestedEventObservationUsesCanonicalAdmission(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{canonicalOutcomes: []bool{true, false}}
	processor, err := NewProcessor(silentLogger(), fake, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	checkpoints := &checkpointRecorder{}
	processor.SetCheckpointWriter(checkpoints)
	payload := []byte(validEventFixture)
	event := nostr.ParseAndValidate(payload, nostr.Options{})
	if !event.Valid() {
		t.Fatalf("invalid fixture: %v", event.Err)
	}
	received := time.Now().Add(-time.Second)
	if err := processor.HandleEventObservation(t.Context(), "wss://relay.one", payload, received, "other-event"); err == nil {
		t.Fatal("event lookup accepted a different signed event")
	}
	processor.SetTrustGate(TrustGateModeTrustedOnly, &fakeTrustedAuthors{loaded: true}, &fakeTargetChecker{})
	if err := processor.HandleEventObservation(t.Context(), "wss://relay.one", payload, received, event.Event.ID); err == nil {
		t.Fatal("event lookup bypassed the canonical trust gate")
	}
	if fake.canonicalWrites != 0 || len(fake.invalidWrites) != 0 {
		t.Fatal("refused lookup changed durable event state")
	}
	processor.SetTrustGate(TrustGateModeOpen, nil, nil)
	for _, observedAt := range []time.Time{received, received.Add(-time.Second)} {
		if err := processor.HandleEventObservation(t.Context(), "wss://relay.one", payload, observedAt, event.Event.ID); err != nil {
			t.Fatal(err)
		}
		if fake.lastRelay != "wss://relay.one" || !fake.lastSeenAt.Equal(observedAt) ||
			!bytes.Equal(fake.lastEvent.RawJSON, event.RawJSON) || fake.lastEvent.Sig != event.Event.Sig {
			t.Fatal("canonical admission did not receive the signed event and its receipt")
		}
	}
	if fake.canonicalWrites != 2 || checkpoints.calls != 0 {
		t.Fatal("event lookup did not use canonical replay semantics or advanced live coverage")
	}
}

const validEventFixture = `{
  "kind": 1,
  "created_at": 1700000000,
  "tags": [
    ["client", "nostrmash"],
    ["t", "test"]
  ],
  "content": "hello from nostrmash fixture",
  "pubkey": "37ce94259421d17a13e04382205c6061323ebc6bbfa46aab1f73e6f93c774a5e",
  "id": "c108c0bfe77ffc3c0e07f1056d0b5d008e2b4e2a8c4197af5b8c7e3582d41f74",
  "sig": "18cefd294b6f23128c635d1e49742b0191b4a6f61179af750d0b06a6f6bde6086a6743380fd368d146236cdd2a3e795180a0176baf96c50e3d789cdec72d26eb"
}`

type fakeStore struct {
	canonicalOutcomes []bool
	canonicalWrites   int
	invalidWrites     []model.InvalidEvent
	provenanceWrites  []string
	lastRelay         string
	lastSeenAt        time.Time
	lastEvent         model.Event
}

func (f *fakeStore) InsertCanonicalEventWithResult(
	ctx context.Context,
	event model.Event,
	tags [][]string,
	relayURL string,
	relaySeenAt time.Time,
) (store.CanonicalInsertResult, error) {
	inserted := true
	if f.canonicalWrites < len(f.canonicalOutcomes) {
		inserted = f.canonicalOutcomes[f.canonicalWrites]
	}
	f.canonicalWrites++
	f.lastRelay, f.lastSeenAt, f.lastEvent = relayURL, relaySeenAt, event
	return store.CanonicalInsertResult{EventInserted: inserted}, nil
}

func (f *fakeStore) InsertGuardedNote(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, seenAt time.Time) (store.CanonicalInsertResult, error) {
	return f.InsertCanonicalEventWithResult(ctx, event, tags, relayURL, seenAt)
}

func (f *fakeStore) InsertGuardedProfile(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, seenAt time.Time) (store.CanonicalInsertResult, error) {
	return f.InsertCanonicalEventWithResult(ctx, event, tags, relayURL, seenAt)
}

func (f *fakeStore) InsertInvalidEvent(ctx context.Context, invalid model.InvalidEvent) error {
	f.invalidWrites = append(f.invalidWrites, invalid)
	return nil
}

func (f *fakeStore) RecordKindCensus(context.Context, string, string, int, int64) (bool, error) {
	return false, nil
}

func (f *fakeStore) InsertEventRelayProvenance(
	ctx context.Context,
	eventID string,
	relayURL string,
	seenAt time.Time,
	pubkey string,
) error {
	f.provenanceWrites = append(f.provenanceWrites, eventID+"|"+relayURL+"|"+pubkey)
	return nil
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

type replaySafeStore struct {
	seenIDs       map[string]struct{}
	insertedCount int
	totalWrites   int
}

func (s *replaySafeStore) InsertCanonicalEventWithResult(
	ctx context.Context,
	event model.Event,
	tags [][]string,
	relayURL string,
	relaySeenAt time.Time,
) (store.CanonicalInsertResult, error) {
	s.totalWrites++
	if _, exists := s.seenIDs[event.ID]; exists {
		return store.CanonicalInsertResult{EventInserted: false}, nil
	}
	s.seenIDs[event.ID] = struct{}{}
	s.insertedCount++
	return store.CanonicalInsertResult{EventInserted: true}, nil
}

func (s *replaySafeStore) InsertInvalidEvent(ctx context.Context, invalid model.InvalidEvent) error {
	return nil
}

func (s *replaySafeStore) RecordKindCensus(context.Context, string, string, int, int64) (bool, error) {
	return false, nil
}

func (s *replaySafeStore) InsertEventRelayProvenance(
	ctx context.Context,
	eventID string,
	relayURL string,
	seenAt time.Time,
	pubkey string,
) error {
	return nil
}

type checkpointRecorder struct {
	calls        int
	maxCreatedAt int64
}

func (r *checkpointRecorder) MarkEventProcessed(
	ctx context.Context,
	relayURL string,
	eventID string,
	createdAt int64,
) error {
	r.calls++
	if createdAt > r.maxCreatedAt {
		r.maxCreatedAt = createdAt
	}
	return nil
}
