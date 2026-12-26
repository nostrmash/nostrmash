package relaylookup

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestExactEventLookupSharesWorkAndCachesCompletedMiss(t *testing.T) {
	before := waiterValues(t, "event")
	var calls atomic.Int32
	started := make(chan struct{})
	unblock := make(chan struct{})
	done := sync.OnceFunc(func() { close(unblock) })
	defer done()
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-unblock:
		case <-t.Context().Done():
			return
		}
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewSplitClient(Config{EventURLs: []string{relay}, Bounded: true, Timeout: 2 * time.Second})
	key := []string{strings.Repeat("a", 64)}
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "http_client")
	owner, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := client.FetchObservedEventsByIDs(owner, key)
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first lookup did not reach the relay")
	}
	follower := make(chan error, 1)
	go func() {
		_, err := client.FetchObservedEventsByIDs(ctx, key)
		follower <- err
	}()
	waitLookupTestCondition(t, func() bool {
		client.events.mu.Lock()
		defer client.events.mu.Unlock()
		for _, active := range client.events.pending {
			return active.waiters == 2
		}
		return false
	})
	if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("short-deadline owner returned %v", err)
	}
	done()
	if err := <-follower; err != nil {
		t.Fatalf("follower lost the shared relay read: %v", err)
	}
	for range 2 {
		if found, err := client.FetchObservedEventsByIDs(ctx, key); len(found) != 0 || err != nil {
			t.Fatalf("expected a complete miss, got %v, %v", found, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("repeated misses made %d relay calls", calls.Load())
	}
	assertWaiterDelta(t, "event", before, map[string]float64{"leader/waiter_deadline": 1, "follower/miss": 1, "negative_cache/miss": 2})
}

func TestExactEventLookupDoesNotCacheIncompleteReads(t *testing.T) {
	var calls atomic.Int32
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		calls.Add(1)
		_ = conn.WriteJSON([]any{"CLOSED", sub, "temporary failure"})
	})
	client := NewSplitClient(Config{EventURLs: []string{relay}, Bounded: true, Timeout: time.Second})
	key := []string{strings.Repeat("a", 64)}
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
	for range 2 {
		if _, err := client.FetchObservedEventsByIDs(ctx, key); err == nil {
			t.Fatal("incomplete relay response became a completed miss")
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("incomplete response was reused across lookups, calls %d", calls.Load())
	}
}

func TestExactEventLookupCancelsIOAfterLastWaiterLeaves(t *testing.T) {
	started := make(chan struct{})
	disconnected := make(chan struct{})
	relay := profileLookupRelay(t, func(conn *websocket.Conn, _ string, _ []string) {
		close(started)
		_, _, _ = conn.ReadMessage()
		close(disconnected)
	})
	client := NewSplitClient(Config{EventURLs: []string{relay}, Bounded: true, Timeout: 3 * time.Second})
	key := []string{strings.Repeat("a", 64)}
	ctx, cancel := context.WithCancel(readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client"))
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := client.FetchObservedEventsByIDs(ctx, key)
		finished <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("lookup did not reach relay")
	}
	cancel()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("abandoned lookup returned %v", err)
	}
	select {
	case <-disconnected:
	case <-time.After(time.Second):
		t.Fatal("last waiter left but relay I/O remained open")
	}
	waitLookupTestCondition(t, func() bool {
		client.events.mu.Lock()
		defer client.events.mu.Unlock()
		return len(client.events.pending) == 0 && len(client.events.misses) == 0
	})
}

func waitLookupTestCondition(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("shared lookup did not reach the expected state")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestExactEventLookupRechecksCachedMissWhenRelayReadySetChanges(t *testing.T) {
	priv, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	signed := buildSignedEvent(t, priv, time.Now().Unix(), 1, "available on replacement")
	key := signed["id"].(string)
	first := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	replacement := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EVENT", sub, signed})
	})
	client := NewSplitClient(Config{EventURLs: []string{first, replacement}, Bounded: true, MaxFanout: 1})
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
	if found, err := client.FetchObservedEventsByIDs(ctx, []string{key}); err != nil || len(found) != 0 {
		t.Fatalf("initial selected relay did not complete a miss: %v, %v", found, err)
	}
	client.markDialFailure(first)
	if found, err := client.FetchObservedEventsByIDs(ctx, []string{key}); err != nil || len(found) != 1 {
		t.Fatalf("cached miss masked the new relay selection: %v, %v", found, err)
	}
}

func TestExactEventLookupFindsAnEventPublishedDuringMissTTL(t *testing.T) {
	priv, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	signed := buildSignedEvent(t, priv, time.Now().Unix(), 1, "arrived after a complete miss")
	key := signed["id"].(string)
	var available atomic.Bool
	var calls atomic.Int32
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		calls.Add(1)
		if available.Load() {
			_ = conn.WriteJSON([]any{"EVENT", sub, signed})
			return
		}
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewSplitClient(Config{EventURLs: []string{relay}, Bounded: true, MaxFanout: 1})
	var offset atomic.Int64
	client.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
	if found, err := client.FetchObservedEventsByIDs(ctx, []string{key}); err != nil || len(found) != 0 {
		t.Fatalf("initial relay miss: %v, %v", found, err)
	}
	available.Store(true)
	if found, err := client.FetchObservedEventsByIDs(ctx, []string{key}); err != nil || len(found) != 0 || calls.Load() != 1 {
		t.Fatalf("completed miss was not reused during its existing TTL: %v, %v", found, err)
	}
	offset.Store(int64(exactEventMissTTL))
	if found, err := client.FetchObservedEventsByIDs(ctx, []string{key}); err != nil || len(found) != 1 || calls.Load() != 2 {
		t.Fatalf("new signed event remained hidden after the TTL: %v, %v", found, err)
	}
}
