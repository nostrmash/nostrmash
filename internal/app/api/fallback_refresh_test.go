package appapi

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/relaylookup"
)

type stubEventFallbackRanker struct {
	urls []string
	err  error
}

func (s stubEventFallbackRanker) ListFastHealthyLookupRelays(context.Context, int) ([]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	return append([]string(nil), s.urls...), nil
}

func TestRefreshEventFallbackRelays_PrefersRankedHealthyRelays(t *testing.T) {
	client := relaylookup.NewSplitClient(relaylookup.Config{
		EventURLs:   []string{"wss://relay.primal.net", "wss://purplepag.es"},
		ProfileURLs: []string{"wss://purplepag.es"},
		Timeout:     time.Second,
		MaxFanout:   3,
	})
	refreshEventFallbackRelays(
		context.Background(),
		slog.Default(),
		client,
		stubEventFallbackRanker{urls: []string{"wss://nostr.mom", "wss://purplepag.es", "wss://nos.lol"}},
		[]string{"wss://relay.primal.net", "wss://nos.lol"},
		3,
	)
	got := client.EventRelays()
	want := []string{"wss://nostr.mom", "wss://nos.lol", "wss://relay.primal.net"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("event relays: got %#v want %#v", got, want)
	}
	if profiles := client.ProfileRelays(); !reflect.DeepEqual(profiles, []string{"wss://purplepag.es"}) {
		t.Fatalf("profile relays must stay directory-only, got %#v", profiles)
	}
}

func TestRefreshEventFallbackRelays_KeepsStaticFloorOnRegistryError(t *testing.T) {
	client := relaylookup.NewSplitClient(relaylookup.Config{
		EventURLs:   []string{"wss://nos.lol", "wss://purplepag.es"},
		ProfileURLs: []string{"wss://purplepag.es"},
		Timeout:     time.Second,
		MaxFanout:   3,
	})
	before := client.EventRelays()
	refreshEventFallbackRelays(
		context.Background(),
		slog.Default(),
		client,
		stubEventFallbackRanker{err: errors.New("registry unavailable")},
		[]string{"wss://nos.lol"},
		3,
	)
	if got := client.EventRelays(); !reflect.DeepEqual(got, before) {
		t.Fatalf("expected static floor to remain, got %#v want %#v", got, before)
	}
}

func TestRefreshEventFallbackRelays_StartsFromRegistryOnly(t *testing.T) {
	client := relaylookup.NewSplitClient(relaylookup.Config{Bounded: true, MaxFanout: 3, PublicOnly: true})
	if client.Enabled() {
		t.Fatal("expected no lookup endpoints before discovery")
	}
	urls := []string{"wss://first.example", "wss://second.example", "wss://third.example", "wss://backup.example"}
	refreshEventFallbackRelays(t.Context(), slog.Default(), client, stubEventFallbackRanker{urls: urls}, nil, 3)
	if !client.Enabled() || !reflect.DeepEqual(client.EventRelays(), urls) {
		t.Fatalf("registry candidates = %v", client.EventRelays())
	}
}

func TestConfiguredRankingRefreshKeepsLookupDestinations(t *testing.T) {
	client := relaylookup.NewSplitClient(relaylookup.Config{
		EventURLs:   []string{"wss://fixed.example", "wss://backup.example"},
		ProfileURLs: []string{"wss://profile.example"},
		Bounded:     true,
	})
	before := client.EventRelays()
	health := &stubLookupRelayHealth{ready: map[string]struct{}{
		"wss://fixed.example": {}, "wss://profile.example": {}, "wss://unconfigured.example": {},
	}}
	refreshConfiguredRankingEligibility(t.Context(), slog.Default(), client, health)
	if !reflect.DeepEqual(client.EventRelays(), before) ||
		!reflect.DeepEqual(client.ProfileRelays(), []string{"wss://profile.example"}) {
		t.Fatal("configured ranking changed the guarded runtime destinations")
	}
	if !reflect.DeepEqual(health.requests, [][]string{{"wss://fixed.example", "wss://backup.example", "wss://profile.example"}}) {
		t.Fatalf("unexpected registry health query: %v", health.requests)
	}
}
