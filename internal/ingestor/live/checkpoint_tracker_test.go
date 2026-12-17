package live

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/model"
)

func TestCheckpointTracker_PersistsLifecycleTimestamps(t *testing.T) {
	store := &trackerStoreStub{}
	tracker, err := NewCheckpointTracker(slog.Default(), store, "default_v1", time.Hour)
	if err != nil {
		t.Fatalf("new tracker: %v", err)
	}
	base := time.Date(2026, 4, 5, 11, 0, 0, 0, time.UTC)
	tracker.nowFn = func() time.Time { return base }

	if err := tracker.SetRelayStatus(context.Background(), "wss://relay.one", relay.StateHealthy, ""); err != nil {
		t.Fatalf("set healthy: %v", err)
	}
	base = base.Add(2 * time.Minute)
	if err := tracker.SetRelayStatus(context.Background(), "wss://relay.one", relay.StateErrored, "timeout"); err != nil {
		t.Fatalf("set errored: %v", err)
	}

	latest := store.latest("wss://relay.one")
	if latest == nil {
		t.Fatal("expected persisted checkpoint")
	}
	if latest.LastConnectedAt == nil {
		t.Fatal("expected last_connected_at")
	}
	if latest.LastDisconnectedAt == nil {
		t.Fatal("expected last_disconnected_at")
	}
	if latest.LastError == nil || *latest.LastError != "timeout" {
		t.Fatalf("unexpected last_error: %v", latest.LastError)
	}
	if latest.LastErrorAt == nil {
		t.Fatal("expected last_error_at")
	}
	if latest.Status != model.CheckpointErrored {
		t.Fatalf("unexpected status: %s", latest.Status)
	}
}

func TestCheckpointTracker_ReconnectCountAndStateNormalization(t *testing.T) {
	store := &trackerStoreStub{}
	tracker, err := NewCheckpointTracker(slog.Default(), store, "default_v1", time.Hour)
	if err != nil {
		t.Fatalf("new tracker: %v", err)
	}

	if err := tracker.SetRelayStatus(context.Background(), "wss://relay.one", relay.StateConnecting, ""); err != nil {
		t.Fatalf("set connecting #1: %v", err)
	}
	if err := tracker.SetRelayStatus(context.Background(), "wss://relay.one", relay.StateConnecting, ""); err != nil {
		t.Fatalf("set connecting #2: %v", err)
	}
	if err := tracker.SetRelayStatus(context.Background(), "wss://relay.one", relay.StateLagging, ""); err != nil {
		t.Fatalf("set lagging: %v", err)
	}
	if err := tracker.SetRelayStatus(context.Background(), "wss://relay.one", relay.StateDisconnected, ""); err != nil {
		t.Fatalf("set disconnected: %v", err)
	}

	latest := store.latest("wss://relay.one")
	if latest == nil {
		t.Fatal("expected persisted checkpoint")
	}
	if latest.ReconnectCount != 2 {
		t.Fatalf("unexpected reconnect count: got=%d want=2", latest.ReconnectCount)
	}
	if latest.Status != model.CheckpointDisconnected {
		t.Fatalf("unexpected final status: %s", latest.Status)
	}
	if latest.LastDisconnectedAt == nil {
		t.Fatal("expected last_disconnected_at")
	}
}

func TestCheckpointTrackerKeepsStoredEventsBoundarySeparateFromResumeCursor(t *testing.T) {
	store := &trackerStoreStub{}
	tracker, err := NewCheckpointTracker(slog.Default(), store, "default_v1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	const url = "wss://relay.one"
	seen := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	since, eventTime := seen.Unix()-1000, seen.Unix()-30
	if err := tracker.MarkEventProcessed(ctx, url, "event", eventTime); err != nil {
		t.Fatal(err)
	}
	if err := tracker.RecordStoredEvents(ctx, url, relay.StoredEventsBoundary{Since: since, SeenAt: seen}); err != nil {
		t.Fatal(err)
	}
	if err := tracker.RecordStoredEvents(ctx, url, relay.StoredEventsBoundary{Since: since - 7200, SeenAt: seen.Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := tracker.SetRelayStatus(ctx, url, relay.StateConnecting, ""); err != nil {
		t.Fatal(err)
	}
	got := store.latest(url)
	if got == nil || got.Since == nil || *got.Since != eventTime ||
		got.EOSESince == nil || *got.EOSESince != since || got.EOSESeenAt == nil || !got.EOSESeenAt.Equal(seen) {
		t.Fatalf("reconnect or older acknowledgement changed the observation: %+v", got)
	}
}

func TestCheckpointTrackerKeepsFutureEventTimesOutOfTheResumeCursor(t *testing.T) {
	ctx := t.Context()
	const url = "wss://relay.one"
	now := time.Unix(2_000, 0).UTC()
	badCursor := now.Unix() + 900
	store := &trackerStoreStub{checkpoints: map[string]model.IngestCheckpoint{
		url + "|live|default_v1": {RelayURL: url, Mode: model.ModeLive, FilterGroup: "default_v1",
			Since: &badCursor, LastProgressAt: &now},
	}}
	tracker, err := NewCheckpointTracker(slog.Default(), store, "default_v1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	tracker.nowFn = func() time.Time { return now }
	if err := tracker.MarkEventProcessed(ctx, url, "legacy-recovery", 1_900); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if err := tracker.MarkEventProcessed(ctx, url, "future", badCursor); err != nil {
		t.Fatal(err)
	}
	if err := tracker.FlushRelay(ctx, url); err != nil {
		t.Fatal(err)
	}
	if got := store.latest(url); got.Since == nil || *got.Since != 1_900 ||
		got.LastEventID == nil || *got.LastEventID != "future" || got.LastProgressAt == nil || !got.LastProgressAt.Equal(now) {
		t.Fatalf("unexpected checkpoint: %+v", got)
	}
}

type trackerStoreStub struct {
	checkpoints map[string]model.IngestCheckpoint
}

func (s *trackerStoreStub) GetIngestCheckpoint(
	_ context.Context,
	relayURL string,
	mode string,
	filterGroup string,
) (*model.IngestCheckpoint, error) {
	if s.checkpoints == nil {
		return nil, nil
	}
	cp, ok := s.checkpoints[relayURL+"|"+mode+"|"+filterGroup]
	if !ok {
		return nil, nil
	}
	c := cp
	return &c, nil
}

func (s *trackerStoreStub) UpsertIngestCheckpoint(_ context.Context, checkpoint model.IngestCheckpoint) error {
	if s.checkpoints == nil {
		s.checkpoints = make(map[string]model.IngestCheckpoint)
	}
	key := checkpoint.RelayURL + "|" + checkpoint.Mode + "|" + checkpoint.FilterGroup
	s.checkpoints[key] = checkpoint
	return nil
}

func (s *trackerStoreStub) latest(relayURL string) *model.IngestCheckpoint {
	if s.checkpoints == nil {
		return nil
	}
	key := relayURL + "|" + model.ModeLive + "|default_v1"
	cp, ok := s.checkpoints[key]
	if !ok {
		return nil
	}
	c := cp
	return &c
}
