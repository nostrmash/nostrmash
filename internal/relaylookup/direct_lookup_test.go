package relaylookup

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestDirectEventLookupRequiresCompleteRelayMiss(t *testing.T) {
	complete := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	stalled := profileLookupRelay(t, func(conn *websocket.Conn, _ string, _ []string) {
		_, _, _ = conn.ReadMessage()
	})
	client := NewClient([]string{complete, stalled}, 250*time.Millisecond, 2)
	ids := []string{strings.Repeat("a", 64)}
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")

	events, err := client.FetchEventsByIDs(t.Context(), ids)
	if len(events) != 0 || err != nil {
		t.Fatalf("legacy caller got %v, %v", events, err)
	}
	for name, lookup := range map[string]func() error{
		"read-only": func() error {
			_, err := client.FetchEventsByIDs(ctx, ids)
			return err
		},
		"guarded": func() error {
			_, err := client.FetchObservedEventsByIDs(ctx, ids)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := lookup()
			if !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("want incomplete with timeout, got %v", err)
			}
		})
	}
	completeOnly := NewClient([]string{complete}, 250*time.Millisecond, 1)
	if found, err := completeOnly.FetchObservedEventsByIDs(ctx, ids); len(found) != 0 || err != nil {
		t.Fatalf("completed miss got %v, %v", found, err)
	}

	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, labels := range []string{
		`phase="connect",relay_group="general",result="connected"`,
		`phase="response",relay_group="general",result="eose"`,
		`phase="response",relay_group="general",result="timeout"`,
	} {
		want := `nostrmash_lookup_relay_phase_duration_seconds_count{entity="event",` + labels + "}"
		if !strings.Contains(scrape.Body.String(), want) {
			t.Errorf("missing series %s", want)
		}
	}
}

func TestThreadCompletionIsLimitedToNativeFocus(t *testing.T) {
	ids := []string{strings.Repeat("b", 64)}
	native := readmodel.WithLookupOrigin(t.Context(), readmodel.LookupOriginNative)
	focus := readmodel.WithFallbackSurface(native, readmodel.FallbackThreadFocus)
	primal := readmodel.WithFallbackSurface(readmodel.WithLookupOrigin(t.Context(), readmodel.LookupOriginPrimal), readmodel.FallbackThreadFocus)
	ancestor := readmodel.WithFallbackSurface(native, readmodel.FallbackThreadAncestors)
	for _, ctx := range []context.Context{primal, ancestor, t.Context()} {
		if wantsEventCompletion(ctx) {
			t.Fatal("unrelated caller now requires native focus evidence")
		}
	}
	noRelays := &Client{publicOnly: true}
	if _, err := noRelays.FetchObservedEventsByIDs(focus, ids); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("no relays: %v", err)
	}
	complete := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) { _ = conn.WriteJSON([]any{"EOSE", sub}) })
	stalled := profileLookupRelay(t, func(conn *websocket.Conn, _ string, _ []string) { _, _, _ = conn.ReadMessage() })
	for _, tc := range []struct {
		relays     []string
		incomplete bool
	}{{[]string{complete}, false}, {[]string{complete, stalled}, true}} {
		client := NewClient(tc.relays, 250*time.Millisecond, len(tc.relays))
		found, err := client.FetchObservedEventsByIDs(focus, ids)
		if len(found) > 0 || (tc.incomplete && !errors.Is(err, readmodel.ErrFallbackLookupIncomplete)) || (!tc.incomplete && err != nil) {
			t.Fatalf("peers=%d events=%d err=%v", len(tc.relays), len(found), err)
		}
	}
}

func TestSelectLookupRelaysPromotesOneRelayWithinExistingFanout(t *testing.T) {
	pool := []string{"a", "b", "c", "d", "e"}
	for _, test := range []struct {
		wanted string
		last   string
	}{
		{wanted: "d", last: "d"},
		{wanted: "a", last: "c"},
		{wanted: "outside", last: "c"},
	} {
		got := selectLookupRelays(pool, 3, test.wanted)
		if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != test.last {
			t.Fatalf("relay %s produced %v", test.wanted, got)
		}
	}
	if pool[2] != "c" {
		t.Fatal("routing changed the default pool for other callers")
	}
}

func TestRegistryOnlyColdStartDoesNotConfirmMisses(t *testing.T) {
	client := NewSplitClient(Config{PublicOnly: true, Bounded: true, MaxFanout: 3})
	key := strings.Repeat("a", 64)
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
	if _, err := client.FetchObservedEventsByIDs(ctx, []string{key}); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("registry cold start event lookup = %v", err)
	}
	ctx = readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
	if _, err := client.FetchProfilesByPubkeys(ctx, []string{key}); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("registry cold start profile lookup = %v", err)
	}
}
