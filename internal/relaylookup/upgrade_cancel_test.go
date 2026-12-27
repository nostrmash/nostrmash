package relaylookup

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The peer has the full upgrade request but never writes a response.
func stalledUpgrade(t *testing.T) (string, <-chan struct{}, <-chan struct{}) {
	t.Helper()
	started, closed, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(closed)
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); server.Close() })
	return "ws" + strings.TrimPrefix(server.URL, "http"), started, closed
}

func TestSignedMatchInterruptsPendingUpgrade(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	note := buildSignedEvent(t, key, time.Now().Unix(), 1, "wanted")
	id := note["id"].(string)
	url, started, closed := stalledUpgrade(t)
	peer := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			return
		}
		_ = conn.WriteJSON([]any{"EVENT", sub, note})
		_, _, _ = conn.ReadMessage()
	})
	c := NewSplitClient(Config{EventURLs: []string{url, peer}, Timeout: 2 * time.Second, Bounded: true})
	ctx, cancel := context.WithTimeout(readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "http_client"), time.Second)
	defer cancel()
	start := time.Now()
	found, err := c.FetchObservedEventsByIDs(ctx, []string{id})
	t.Logf("elapsed %v", time.Since(start))
	if err != nil || len(found) != 1 || len(found[id].RelayObservations) != 1 {
		t.Fatalf("missing signed observation, %d results, err %v", len(found), err)
	}
	if len(c.lookupSlots) != 0 || len(c.readyRelays(c.EventRelays())) != 2 {
		t.Fatal("lookup leaked a slot or penalized a canceled peer")
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("unfinished upgrade survived the signed match")
	}
}

func TestCallerCancellationInterruptsPendingUpgrade(t *testing.T) {
	url, started, closed := stalledUpgrade(t)
	c := NewSplitClient(Config{EventURLs: []string{url}, Timeout: 3 * time.Second, Bounded: true})
	ctx, cancel := context.WithCancel(readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client"))
	defer cancel()
	done := make(chan error, 1)
	id := strings.Repeat("a", 64)
	go func() { _, err := c.FetchObservedEventsByIDs(ctx, []string{id}); done <- err }()
	select {
	case <-started:
		cancel()
	case <-time.After(time.Second):
		t.Fatal("no upgrade")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("wanted caller cancellation, got %v", err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("client kept the TCP socket after cancellation")
	}
	until := time.Now().Add(time.Second)
	for {
		c.events.mu.Lock()
		pending, misses := len(c.events.pending), len(c.events.misses)
		c.events.mu.Unlock()
		if pending == 0 {
			if misses != 0 || len(c.lookupSlots) != 0 || len(c.readyRelays(c.EventRelays())) != 1 {
				t.Fatal("canceled flight changed evidence or retained a slot")
			}
			break
		}
		if time.Now().After(until) {
			t.Fatal("canceled flight did not drain")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestUpgradeStillRequiredForNegativeResult(t *testing.T) {
	url, started, _ := stalledUpgrade(t)
	complete := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		select {
		case <-started:
		case <-time.After(time.Second):
			return
		}
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	c := NewSplitClient(Config{EventURLs: []string{url, complete}, Timeout: 250 * time.Millisecond, Bounded: true})
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "http_client")
	found, err := c.FetchObservedEventsByIDs(ctx, []string{strings.Repeat("a", 64)})
	if len(found) > 0 || !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want incomplete with timeout, got %d events, err %v", len(found), err)
	}
	c.events.mu.Lock()
	defer c.events.mu.Unlock()
	if len(c.events.misses) > 0 {
		t.Fatal("cached an incomplete negative")
	}
}
