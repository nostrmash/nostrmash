package query

import (
	"context"
	"encoding/json"
	"errors"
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

func TestBridgePolicyFailureStopsDirectRetries(t *testing.T) {
	for _, surface := range []readmodel.FallbackSurface{readmodel.FallbackNoteSummary, readmodel.FallbackEventByID} {
		calls := 0
		svc := mustNewServiceWithOptions(t, fakeReader{getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) { return nil, store.ErrNotFound }}, ServiceOptions{
			FallbackFetchMaxAttempts: 3, FallbackReader: fakeFallbackReader{},
			GuardedEventLookup: func(ctx context.Context, _ string) (json.RawMessage, error) {
				calls++
				if surface != readmodel.FallbackSurfaceFrom(ctx) {
					t.Fatal("surface changed")
				}
				return nil, &readmodel.LookupWriteError{Err: readmodel.ErrBridgePolicyUnavailable, Stage: "write_admission", Reason: "policy_unavailable"}
			},
		})
		ctx := readmodel.WithDirectLookup(t.Context(), surface, "unspecified")
		var err error
		if surface == readmodel.FallbackNoteSummary {
			_, err = svc.GetNotePageSummary(ctx, "one", false)
		} else {
			_, err = svc.GetDirectEventByID(ctx, "one")
		}
		if !errors.Is(err, readmodel.ErrDirectLookupUnavailable) || !errors.Is(err, readmodel.ErrBridgePolicyUnavailable) || calls != 1 {
			t.Fatalf("calls %d, err %v", calls, err)
		}
	}
}
