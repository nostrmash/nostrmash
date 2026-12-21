package relaylookup

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestExactEventLookupSharesWorkAndCachesCompletedMiss(t *testing.T) {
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
	owner, cancel := context.WithCancel(ctx)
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
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled owner returned %v", err)
	}
	done()
	for range 2 {
		if found, err := client.FetchObservedEventsByIDs(ctx, key); len(found) != 0 || err != nil {
			t.Fatalf("expected a complete miss, got %v, %v", found, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("repeated misses made %d relay calls", calls.Load())
	}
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
