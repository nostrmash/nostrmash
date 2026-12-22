package relaylookup

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Record the keys actually sent to the relay, and let each test end the read
// with either EOSE or a disconnected socket.
func profileLookupRelay(t *testing.T, respond func(*websocket.Conn, string, []string)) string {
	t.Helper()
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		var frame []json.RawMessage
		if err := conn.ReadJSON(&frame); err != nil || len(frame) != 3 {
			t.Errorf("invalid REQ: %v", err)
			return
		}
		var sub string
		var filter struct{ Authors []string }
		if err := json.Unmarshal(frame[1], &sub); err != nil {
			t.Error(err)
			return
		}
		if err := json.Unmarshal(frame[2], &filter); err != nil {
			t.Error(err)
			return
		}
		respond(conn, sub, filter.Authors)
	}))
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func TestProfileLookupOverlappingBatchesAndExpiry(t *testing.T) {
	a, b, c := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	requests := make(chan []string, 4)
	release := make(chan struct{})
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, keys []string) {
		requests <- keys
		<-release
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewClient([]string{relay}, 3*time.Second, 1)
	now := time.Now()
	client.now = func() time.Time { return now }
	lookup := func(ctx context.Context, keys ...string) error {
		_, err := client.FetchProfilesByPubkeys(ctx, keys)
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	result := make(chan error, 2)
	go func() { result <- lookup(firstCtx, a, b) }()
	var first, second []string
	select {
	case first = <-requests:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() { result <- lookup(ctx, b, c) }()
	select {
	case second = <-requests:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelFirst()
	close(release)
	if len(first) != 2 || len(second) != 1 || second[0] != c {
		t.Fatalf("relay batches %v, %v", first, second)
	}
	for range 2 {
		if err := <-result; err != nil && err != context.Canceled {
			t.Fatal(err)
		}
	}
	if err := lookup(ctx, a, b, c); err != nil {
		t.Fatal(err)
	}
	select {
	case keys := <-requests:
		t.Fatalf("repeated confirmed misses %v", keys)
	default:
	}
	now = now.Add(time.Minute)
	if err := lookup(ctx, a); err != nil {
		t.Fatal(err)
	}
	select {
	case keys := <-requests:
		if len(keys) != 1 || keys[0] != a {
			t.Fatal(keys)
		}
	default:
		t.Fatal("expired miss was not retried")
	}
}

func TestProfileLookupDoesNotCacheIncompleteReads(t *testing.T) {
	for _, test := range []string{"disconnect", "timeout", "wrong subscription", "partial relay failure", "relay cooling down"} {
		t.Run(test, func(t *testing.T) {
			var calls atomic.Int32
			one := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				calls.Add(1)
				switch test {
				case "timeout":
					_, _, _ = conn.ReadMessage()
				case "wrong subscription":
					_ = conn.WriteJSON([]any{"EOSE", "another"})
				case "partial relay failure", "relay cooling down":
					_ = conn.WriteJSON([]any{"EOSE", sub})
				}
			})
			relays := []string{one}
			if test == "partial relay failure" || test == "relay cooling down" {
				relays = append(relays, profileLookupRelay(t, func(*websocket.Conn, string, []string) {}))
			}
			client := NewClient(relays, 200*time.Millisecond, len(relays))
			if test == "relay cooling down" {
				client.markDialFailure(relays[1])
			}
			keys := []string{strings.Repeat("a", 64)}
			legacy, err := client.FetchProfilesByPubkeys(t.Context(), keys)
			if err != nil || len(legacy) != 0 {
				t.Fatalf("legacy callers receive an empty best-effort result: %v, %v", legacy, err)
			}
			ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
			found, err := client.FetchProfilesByPubkeys(ctx, keys)
			if len(found) != 0 || !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
				t.Fatalf("want an incomplete direct lookup: %v, %v", found, err)
			}
			if test == "timeout" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("want deadline exceeded, got %v", err)
			}
			if calls.Load() != 2 {
				t.Fatalf("relay requests = %d, want 2", calls.Load())
			}
		})
	}
}

func TestProfileMissDoesNotHideMetadataAfterRelayScopeChanges(t *testing.T) {
	for _, change := range []string{"pool", "cooldown"} {
		t.Run(change, func(t *testing.T) {
			key, err := btcec.NewPrivateKey()
			if err != nil {
				t.Fatal(err)
			}
			newer := buildSignedKind0Event(t, key, time.Now().Unix(), `{"name":"new profile"}`)
			pubkey := newer["pubkey"].(string)
			var misses atomic.Int32
			missing := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				misses.Add(1)
				if err := conn.WriteJSON([]any{"EOSE", sub}); err != nil {
					t.Error(err)
				}
			})
			covered := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				if err := conn.WriteJSON([]any{"EVENT", sub, newer}); err != nil {
					t.Error(err)
				}
			})
			client := NewSplitClient(Config{EventURLs: []string{missing, covered}, Timeout: time.Second, MaxFanout: 1})
			ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
			for range 2 {
				if found, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey}); err != nil || len(found) != 0 {
					t.Fatalf("initial completed miss: %v, %v", found, err)
				}
			}
			if misses.Load() != 1 {
				t.Fatalf("unchanged scope did not reuse a completed miss: %d relay lookups", misses.Load())
			}
			if change == "pool" {
				client.SetRegistryRelays([]string{covered}, nil, 1)
			} else {
				client.markDialFailure(missing)
			}
			found, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey})
			if err != nil || found[pubkey].MetadataEventID != newer["id"] {
				t.Fatalf("changed scope lost signed metadata: %v, %v", found, err)
			}
		})
	}
}

func TestProfileBatchSurvivesItsFirstCallersDeadline(t *testing.T) {
	t.Run("direct_owner", func(t *testing.T) { testProfileBatchOwnerDeadline(t, false) })
	t.Run("optional_owner", func(t *testing.T) { testProfileBatchOwnerDeadline(t, true) })
}

func testProfileBatchOwnerDeadline(t *testing.T, optionalOwner bool) {
	t.Helper()
	ready, release := make(chan struct{}), make(chan struct{})
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		close(ready)
		select {
		case <-release:
			_ = conn.WriteJSON([]any{"EOSE", sub})
		case <-t.Context().Done():
		}
	})
	client := NewSplitClient(Config{ProfileURLs: []string{relay}, Bounded: true, Timeout: 2 * time.Second})
	key := strings.Repeat("a", 64)
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
	ownerParent := ctx
	if optionalOwner {
		ownerParent = readmodel.WithFallbackSurface(t.Context(), readmodel.FallbackNoteEnrichment)
	}
	owner, cancel := context.WithTimeout(ownerParent, 500*time.Millisecond)
	defer cancel()
	first, follower := make(chan error, 1), make(chan error, 1)
	go func() { _, err := client.FetchProfilesByPubkeys(owner, []string{key}); first <- err }()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("profile lookup did not reach relay")
	}
	go func() { _, err := client.FetchProfilesByPubkeys(ctx, []string{key}); follower <- err }()
	waitLookupTestCondition(t, func() bool {
		client.profiles.mu.Lock()
		defer client.profiles.mu.Unlock()
		batch := client.profiles.pending[key]
		return batch != nil && batch.waiters == 2
	})
	if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("owner returned %v", err)
	}
	close(release)
	if err := <-follower; err != nil {
		t.Fatalf("follower failed after independent owner canceled: %v", err)
	}
}
