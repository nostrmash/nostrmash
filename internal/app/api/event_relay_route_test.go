package appapi

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type stubLookupRelayHealth struct {
	requests [][]string
	ready    map[string]struct{}
}

func (s *stubLookupRelayHealth) FreshLookupRelaySet(_ context.Context, urls []string, _ time.Time) (map[string]struct{}, error) {
	s.requests = append(s.requests, urls)
	return s.ready, nil
}

func TestPreferredEventRelayAcceptsOnlyHealthyApprovedCandidates(t *testing.T) {
	const hint = "wss://hint.example"
	const author = "wss://author.example"
	const disabled = "wss://disabled.example"
	const unrelated = "wss://unlisted.example"
	store := &stubLookupRelayHealth{ready: map[string]struct{}{hint: {}, author: {}, disabled: {}, unrelated: {}}}
	var authorCalls int
	selectRelay := preferredEventRelay(store, func(_ context.Context, key string) ([]string, error) {
		authorCalls++
		if key != "author" {
			t.Fatalf("unexpected author %s", key)
		}
		return []string{unrelated, author}, nil
	}, []string{disabled})
	approved := []string{hint, author, disabled}
	ref := readmodel.EventLookupHint{Author: "author", Relays: []string{unrelated, disabled, "ws://localhost", "WSS://HINT.EXAMPLE/"}}
	if got := selectRelay(t.Context(), ref, approved); got != hint || authorCalls != 0 {
		t.Fatalf("explicit approved hint = %q, author calls = %d", got, authorCalls)
	}
	delete(store.ready, hint)
	if got := selectRelay(t.Context(), ref, approved); got != author || authorCalls != 1 {
		t.Fatalf("known write relay = %q, author calls = %d", got, authorCalls)
	}
	if !reflect.DeepEqual(store.requests, [][]string{{hint}, {hint}, {author}}) {
		t.Fatalf("looked up health outside the approved candidates: %v", store.requests)
	}
}
