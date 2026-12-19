package store_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecycleBackfillPageUsesSignedCursorAndDurableAuthority(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	s := store.NewPostgresStore(pool)
	processor, err := live.NewProcessor(nil, s, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	since, until := now.Add(-time.Hour).Unix(), now.Unix()
	const relay = "wss://relay.example.com"
	consume := func(raw []byte, want *int64, denied bool) {
		t.Helper()
		got, err := processor.HandleBackfillPageEvent(ctx, relay, raw, []int{1, 1244}, &since, &until)
		if (err != nil) != denied || (got == nil) != (want == nil) || (got != nil && *got != *want) {
			t.Fatalf("backfill page receipt=%v want=%v denied=%t: %v", got, want, denied, err)
		}
	}
	checkpoint := model.IngestCheckpoint{RelayURL: relay, Mode: model.ModeBackfill, FilterGroup: "fixture", Status: model.CheckpointRunning}
	if err := s.UpsertIngestCheckpoint(ctx, checkpoint); err != nil {
		t.Fatal(err)
	}
	note, signed := lifecycleSigned(t, 1, now, "signed before the cut")
	consume(bytes.Replace(signed, []byte("signed before the cut"), []byte("forged body"), 1), nil, false)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", note)
	wrongKind, mismatched := lifecycleSigned(t, 7, now, "+")
	consume(mismatched, nil, false)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", wrongKind)
	wrongTime, late := lifecycleSigned(t, 1, now.Add(-2*time.Hour), "outside requested window")
	consume(late, nil, false)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", wrongTime)
	consume(signed, &until, false)
	consume(signed, &until, false)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", note)
	census, observed := lifecycleSigned(t, 1244, now, "census before the cut")
	consume(observed, &until, false)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM kind_census_events WHERE event_id=$1", census)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", census)
	// Simulate reversing a finite policy. Legacy generation zero still holds,
	// but the persisted closure prevents unqualified historical page writes.
	if _, err := pool.Exec(ctx, "UPDATE lifecycle_policy_state SET canonical_closed_before=$1 WHERE singleton", since); err != nil {
		t.Fatal(err)
	}
	newID, newNote := lifecycleSigned(t, 1, now, "historical page after the cut")
	consume(newNote, nil, true)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", newID)
	newCensusID, newCensus := lifecycleSigned(t, 1244, now, "census after the cut")
	consume(newCensus, nil, true)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM kind_census_events WHERE event_id=$1", newCensusID)
	cursor := "999"
	checkpoint.Cursor = &cursor
	if err := s.UpsertIngestCheckpoint(ctx, checkpoint); err == nil {
		t.Fatal("closed history allowed a backfill cursor write")
	}
	before, err := s.GetIngestCheckpoint(ctx, relay, model.ModeBackfill, "fixture")
	if err != nil || before == nil || before.Cursor != nil {
		t.Fatalf("closed history changed the cursor: %+v %v", before, err)
	}
}
