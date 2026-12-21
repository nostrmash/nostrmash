package query

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestNotePageAdmitsPrimaryOnceAndReadsReferenceWithoutAdmission(t *testing.T) {
	primary := json.RawMessage(`{"id":"primary","kind":1,"tags":[["e","reference","","quote"]]}`)
	reference := json.RawMessage(`{"id":"reference","kind":1}`)
	var indexed bool
	var guardedReads, readThroughIDs []string
	reader := fakeReader{
		getEventRawByIDFn: func(_ context.Context, id string) (json.RawMessage, error) {
			if indexed && id == "primary" {
				return primary, nil
			}
			return nil, store.ErrNotFound
		},
	}
	service := mustNewServiceWithOptions(t, reader, ServiceOptions{
		GuardedEventLookup: func(ctx context.Context, id string) (json.RawMessage, error) {
			if readmodel.FallbackSurfaceFrom(ctx) != readmodel.FallbackNoteSummary {
				t.Error("primary note lost its lookup surface")
			}
			guardedReads = append(guardedReads, id)
			indexed = true
			return primary, nil
		},
		FallbackReader: fakeFallbackReader{
			fetchEventsByIDsFn: func(_ context.Context, ids []string) (map[string]json.RawMessage, error) {
				readThroughIDs = append(readThroughIDs, ids...)
				return map[string]json.RawMessage{"reference": reference}, nil
			},
		},
	})
	for range 2 {
		summary, err := service.GetNotePageSummary(t.Context(), "primary", false)
		if err != nil || summary.EventID != "primary" || string(summary.ReferenceEvent) != string(reference) {
			t.Fatalf("unexpected summary: %v, %v", summary, err)
		}
	}
	if !slices.Equal(guardedReads, []string{"primary"}) || !slices.Equal(readThroughIDs, []string{"reference", "reference"}) {
		t.Fatalf("guarded calls %v, read-through calls %v", guardedReads, readThroughIDs)
	}
}
