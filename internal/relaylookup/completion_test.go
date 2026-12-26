package relaylookup

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestExactLookupFinishesOnFirstValidatedMatch(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	note := buildSignedEvent(t, key, time.Now().Unix(), 1, "wanted")
	other := buildSignedEvent(t, key, time.Now().Unix(), 1, "unrelated")
	badSignature := mustDecodeJSONMap(t, readNostrFixture(t, "invalid/bad_signature.json"))
	id := note["id"].(string)
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EOSE", "different-subscription"})
		for _, event := range []map[string]any{badSignature, other, other, note} {
			_ = conn.WriteJSON([]any{"EVENT", sub, event})
		}
		// The match needs to end the lookup even without EOSE.
		_, _, _ = conn.ReadMessage()
	})
	client := NewSplitClient(Config{EventURLs: []string{relay}, Timeout: 2 * time.Second, Bounded: true})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx = readmodel.WithDirectLookup(ctx, readmodel.FallbackNoteSummary, "http_client")
	before := fallbackCounter(t, "nostrmash_lookup_fallback_timeouts_total", "event", readmodel.FallbackNoteSummary)
	found, err := client.FetchObservedEventsByIDs(ctx, []string{id})
	if err != nil || len(found) != 1 || len(found[id].RelayObservations) != 1 {
		t.Fatalf("expected an attributable note before EOSE: %v, %v", found, err)
	}
	if len(client.lookupSlots) != 0 {
		t.Fatal("lookup did not release its slot")
	}
	if got := fallbackCounter(t, "nostrmash_lookup_fallback_timeouts_total", "event", readmodel.FallbackNoteSummary); got != before {
		t.Fatal("intentional cancellation counted as a timeout")
	}
}

func TestExactBatchRequiresDistinctRequestedMatches(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	a := buildSignedEvent(t, key, time.Now().Unix(), 1, "a")
	b := buildSignedEvent(t, key, time.Now().Unix(), 1, "b")
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		for _, note := range []map[string]any{a, a, a, b} {
			_ = conn.WriteJSON([]any{"EVENT", sub, note})
		}
		_, _, _ = conn.ReadMessage()
	})
	client := NewClient([]string{relay}, time.Second, 1)
	found, err := client.FetchObservedEventsByIDs(t.Context(), []string{a["id"].(string), b["id"].(string)})
	if err != nil || len(found) != 2 || len(found[a["id"].(string)].RelayObservations) != 1 {
		t.Fatalf("expected two distinct notes with deduplicated receipts: %v, %v", found, err)
	}
}

func TestExactLookupMissRequiresMatchingEOSE(t *testing.T) {
	for _, test := range []struct {
		name      string
		matched   bool
		invalid   bool
		confirmed bool
	}{
		{name: "unrelated"},
		{name: "matching", matched: true, confirmed: true},
		{name: "matching after invalid event", matched: true, invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				_ = conn.WriteJSON([]any{"EOSE", "unrelated"})
				if test.invalid {
					_ = conn.WriteJSON([]any{"EVENT", sub, json.RawMessage(`{}`)})
				}
				if test.matched {
					_ = conn.WriteJSON([]any{"EOSE", sub})
				}
			})
			client := NewClient([]string{relay}, time.Second, 1)
			ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
			found, err := client.FetchEventsByIDs(ctx, []string{strings.Repeat("a", 64)})
			if len(found) != 0 || (test.confirmed && err != nil) || (!test.confirmed && !errors.Is(err, readmodel.ErrFallbackLookupIncomplete)) {
				t.Fatalf("confirmed miss = %v, got %v, %v", test.confirmed, found, err)
			}
		})
	}
}

func TestProfileComparisonSurvivesDuplicatesAndStopsAtFreshnessBudget(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	old := buildSignedKind0Event(t, key, now-60, `{"name":"old"}`)
	newer := buildSignedKind0Event(t, key, now, `{"name":"new"}`)
	pubkey := newer["pubkey"].(string)
	oldSent := make(chan struct{})
	stalled := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		for range 3 {
			_ = conn.WriteJSON([]any{"EVENT", sub, old})
		}
		close(oldSent)
		_, _, _ = conn.ReadMessage()
	})
	faster := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		<-oldSent
		_ = conn.WriteJSON([]any{"EVENT", sub, newer})
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewSplitClient(Config{ProfileURLs: []string{stalled, faster}, Timeout: 2 * time.Second, Bounded: true})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	found, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey})
	if err != nil || found[pubkey].MetadataEventID != newer["id"] || len(client.lookupSlots) != 0 {
		t.Fatalf("expected the newer signed profile before the stalled relay deadline: %v, %v", found, err)
	}
}

func TestStaleProfileKeepsTimeForAFresherRelay(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	old := buildSignedKind0Event(t, key, now.Add(-2*profileRefreshMetadataAge).Unix(), `{"name":"old"}`)
	newer := buildSignedKind0Event(t, key, now.Unix(), `{"name":"current"}`)
	pubkey := newer["pubkey"].(string)
	oldSent := make(chan struct{})
	first := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EVENT", sub, old})
		_ = conn.WriteJSON([]any{"EOSE", sub})
		close(oldSent)
	})
	second := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		<-oldSent
		time.Sleep(profileFreshnessWindow + 75*time.Millisecond)
		_ = conn.WriteJSON([]any{"EVENT", sub, newer})
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewSplitClient(Config{ProfileURLs: []string{first, second}, Timeout: time.Second, Bounded: true})
	found, err := client.FetchProfilesByPubkeys(t.Context(), []string{pubkey})
	if err != nil || found[pubkey].MetadataEventID != newer["id"] {
		t.Fatalf("expected the newer signed profile after the short comparison window: %v, %v", found, err)
	}
}

func TestBackgroundProfileRefreshUsesSecondaryAndGuardedWriter(t *testing.T) {
	for _, test := range []struct {
		name      string
		baseAge   time.Duration
		foundBase bool
		wantWrite bool
	}{
		{name: "missing", wantWrite: true},
		{name: "stale", baseAge: 40 * 24 * time.Hour, foundBase: true, wantWrite: true},
		{name: "fresh", baseAge: time.Minute, foundBase: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			key, err := btcec.NewPrivateKey()
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			old := buildSignedKind0Event(t, key, now.Add(-test.baseAge).Unix(), `{"name":"old"}`)
			latest := buildSignedKind0Event(t, key, now.Unix(), `{"name":"latest"}`)
			pubkey := latest["pubkey"].(string)
			base := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				if test.foundBase {
					_ = conn.WriteJSON([]any{"EVENT", sub, old})
				}
				_ = conn.WriteJSON([]any{"EOSE", sub})
			})
			secondaryStarted := make(chan []string, 2)
			allowSecondary := make(chan struct{})
			defer close(allowSecondary)
			secondary := profileLookupRelay(t, func(conn *websocket.Conn, sub string, keys []string) {
				secondaryStarted <- keys
				<-allowSecondary
				_ = conn.WriteJSON([]any{"EVENT", sub, latest})
				_ = conn.WriteJSON([]any{"EOSE", sub})
			})
			client := NewSplitClient(Config{ProfileURLs: []string{base}, Timeout: time.Second, Bounded: true})
			written := make(chan readmodel.ObservedProfile, 1)
			client.EnableProfileRefresh(t.Context(), []string{secondary}, func(_ context.Context, p readmodel.ObservedProfile) error {
				written <- p
				return nil
			})
			ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
			found, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey})
			if err != nil || (len(found) != 0) != test.foundBase || (test.foundBase && found[pubkey].MetadataEventID != old["id"]) {
				t.Fatalf("foreground profile must come from its own pool: %v, %v", found, err)
			}
			if !test.wantWrite {
				if len(client.optionalSlots) != 0 {
					t.Fatal("fresh profile triggered background work")
				}
				return
			}
			checkCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if keys := awaitRelayLookupRequest(t, checkCtx, secondaryStarted); len(keys) != 1 || keys[0] != pubkey {
				t.Fatalf("unexpected background query: %v", keys)
			}
			if _, err := client.reserveLookup(readmodel.WithFallbackSurface(t.Context(), readmodel.FallbackSearch), "profile"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
				t.Fatalf("refresh must consume the shared optional slot: %v", err)
			}
			// A second request shares the per-key refresh cooldown.
			if _, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey}); err != nil {
				t.Fatal(err)
			}
			allowSecondary <- struct{}{}
			select {
			case got := <-written:
				if got.MetadataEventID != latest["id"] || len(got.RelayObservations) != 1 || got.RelayObservations[0].RelayURL != secondary || !json.Valid(got.RelayObservations[0].RawJSON) {
					t.Fatalf("expected the signed newer receipt from the secondary relay: %+v", got)
				}
			case <-checkCtx.Done():
				t.Fatal("guarded writer did not receive refreshed profile")
			}
			select {
			case keys := <-secondaryStarted:
				t.Fatalf("duplicate refresh request: %v", keys)
			default:
			}
		})
	}
}

func TestRelayCoverageRequiresEOSEFromRequiredDestinations(t *testing.T) {
	empty := func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EOSE", sub})
	}
	a, b, c := profileLookupRelay(t, empty), profileLookupRelay(t, empty), profileLookupRelay(t, empty)
	client := NewClient([]string{a, b, c}, time.Second, 2)
	for _, test := range []struct {
		name     string
		selected []string
		complete bool
	}{
		{"same order", []string{a, b}, true},
		{"same membership reordered", []string{b, a}, true},
		{"required relay replaced", []string{a, c}, false},
		{"required relay omitted", []string{a}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			page, err := client.querySelectedRelayPages(t.Context(), "event",
				map[string]any{"ids": []string{strings.Repeat("a", 64)}}, relayQueryOptions{},
				relaySelection{required: []string{a, b}, selected: test.selected, cooldown: "unchanged"})
			if err != nil || page.complete != test.complete {
				t.Fatalf("complete=%v err=%v, want complete=%v", page.complete, err, test.complete)
			}
		})
	}
	for _, test := range []struct {
		name      string
		cooldown  bool
		preferred string
	}{
		{"cooled destination replaced", true, ""},
		{"preferred destination substituted", false, c},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.cooldown {
				client.markDialFailure(b)
				t.Cleanup(func() { client.markDialSuccess(b) })
			}
			targets := newLookupTargets([]string{strings.Repeat("a", 64)}, false)
			page, err := client.queryRelayPages(t.Context(), "event", []string{a, b, c},
				map[string]any{"ids": []string{strings.Repeat("a", 64)}},
				relayQueryOptions{targets: targets, fanout: 2, preferred: test.preferred})
			if err != nil || page.complete || !slices.Equal(page.relays, []string{a, c}) {
				t.Fatalf("complete=%v relays=%v err=%v", page.complete, page.relays, err)
			}
		})
	}
}
