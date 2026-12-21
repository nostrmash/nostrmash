package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

type noteVisibilityCheck func(context.Context, []store.GuardedNoteSource) (map[string]bool, error)

func (f noteVisibilityCheck) GuardedNoteReadThrough(ctx context.Context, notes []store.GuardedNoteSource) (map[string]bool, error) {
	return f(ctx, notes)
}

func TestAdmitRecoveredPrimaryNoteUsesGuardedReadThrough(t *testing.T) {
	writerBusy := errors.New("writer busy")
	for _, tc := range []struct {
		name          string
		tags          [][]string
		noReceipt     bool
		visibleChecks int
		write         bool
		writeErr      error
		wantErr       error
	}{
		{name: "public note", visibleChecks: 1, write: true},
		{name: "protected note", tags: [][]string{{"-"}}, visibleChecks: 1},
		{name: "expired note", tags: [][]string{{"expiration", "1"}}, wantErr: readmodel.ErrEventWithheld},
		{name: "no attributable receipt", noReceipt: true, visibleChecks: 1},
		{name: "deletion evidence on first read", wantErr: readmodel.ErrEventWithheld},
		{name: "writer rejects visibility", visibleChecks: 1, write: true,
			writeErr: readmodel.ErrEventWithheld, wantErr: readmodel.ErrEventWithheld},
		{name: "writer allows read-through", visibleChecks: 1, write: true, writeErr: readmodel.ErrLookupReadThrough},
		{name: "busy writer and visible note", visibleChecks: 2, write: true, writeErr: writerBusy},
		{name: "concurrent deletion while writer is busy", visibleChecks: 1, write: true,
			writeErr: writerBusy, wantErr: readmodel.ErrEventWithheld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			note := store.GuardedNoteSource{ID: "note"}
			raw := json.RawMessage(`{"id":"note","kind":1}`)
			observation := readmodel.ObservedEvent{RawJSON: raw}
			if !tc.noReceipt {
				observation.RelayObservations = []readmodel.RelayEventObservation{{RawJSON: raw}}
			}
			checks, writes := 0, 0
			reader := noteVisibilityCheck(func(_ context.Context, items []store.GuardedNoteSource) (map[string]bool, error) {
				checks++
				if len(items) != 1 || items[0] != note {
					t.Fatalf("unexpected visibility check: %v", items)
				}
				return map[string]bool{note.ID: checks <= tc.visibleChecks}, nil
			})
			persist := func(_ context.Context, id string, receipts []readmodel.RelayEventObservation) error {
				writes++
				if id != note.ID || len(receipts) != 1 || string(receipts[0].RawJSON) != string(raw) {
					t.Fatalf("unexpected admission arguments: %q, %v", id, receipts)
				}
				return tc.writeErr
			}
			found, err := admitRecoveredPrimaryNote(t.Context(), reader, persist, note, tc.tags, observation)
			if !errors.Is(err, tc.wantErr) || (err == nil && string(found) != string(raw)) || (err != nil && len(found) != 0) {
				t.Fatalf("lookup got %s, %v, want %v", found, err, tc.wantErr)
			}
			if writes > 1 || (writes == 1) != tc.write {
				t.Fatalf("unexpected number of admission attempts: %d", writes)
			}
			if tc.writeErr == writerBusy && checks != 2 {
				t.Fatalf("write failure must recheck visibility, got %d checks", checks)
			}
		})
	}
}
