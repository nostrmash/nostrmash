package query

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestNotePageAdmitsPrimaryOnceAndReadsReferenceWithoutAdmission(t *testing.T) {
	author := strings.Repeat("a", 64)
	primary := json.RawMessage(`{"id":"primary","kind":1,"pubkey":"` + author + `","tags":[["e","reference","","quote"]]}`)
	reference := json.RawMessage(`{"id":"reference","kind":1}`)
	var indexed bool
	var guardedReads, readThroughIDs, authorReads []string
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
			fetchEventsByIDsFn: func(ctx context.Context, ids []string) (map[string]json.RawMessage, error) {
				if surface := readmodel.FallbackSurfaceFrom(ctx); surface != readmodel.FallbackNoteEnrichment || !surface.Optional() {
					t.Errorf("reference lookup should be optional, got %s", surface)
				}
				readThroughIDs = append(readThroughIDs, ids...)
				return map[string]json.RawMessage{"reference": reference}, nil
			},
			fetchProfilesByPubkeysFn: func(ctx context.Context, pubkeys []string) (map[string]readmodel.ObservedProfile, error) {
				if surface := readmodel.FallbackSurfaceFrom(ctx); surface != readmodel.FallbackNoteEnrichment || !surface.Optional() {
					t.Errorf("author lookup should be optional, got %s", surface)
				}
				authorReads = append(authorReads, pubkeys...)
				return nil, readmodel.ErrFallbackLookupBusy
			},
		},
	})
	for range 2 {
		summary, err := service.GetNotePageSummary(t.Context(), "primary", false)
		if err != nil || summary.EventID != "primary" || string(summary.ReferenceEvent) != string(reference) {
			t.Fatalf("unexpected summary: %v, %v", summary, err)
		}
	}
	if !slices.Equal(authorReads, []string{author, author}) {
		t.Fatalf("author fallback calls %v", authorReads)
	}
	if !slices.Equal(guardedReads, []string{"primary"}) || !slices.Equal(readThroughIDs, []string{"reference", "reference"}) {
		t.Fatalf("guarded calls %v, read-through calls %v", guardedReads, readThroughIDs)
	}
}
