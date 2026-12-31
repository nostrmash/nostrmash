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
		selection := client.profileSelection(ctx, client.profileLookupRelays(), true)
		batch := client.profiles.pending[profileFlightKey{pubkey: key, scope: client.profileScope(selection)}]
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

func TestProfileCacheScopeReorderAndABATransition(t *testing.T) {
	var aCalls, bCalls, cCalls atomic.Int32
	empty := func(counter *atomic.Int32) string {
		return profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
			counter.Add(1)
			_ = conn.WriteJSON([]any{"EOSE", sub})
		})
	}
	a, b, c := empty(&aCalls), empty(&bCalls), empty(&cCalls)
	client := NewSplitClient(Config{EventURLs: []string{a, b, c}, Timeout: time.Second, MaxFanout: 2})
	key := strings.Repeat("a", 64)
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "http_client")
	lookup := func(pool ...string) {
		t.Helper()
		client.SetRegistryRelays(pool, nil, len(pool))
		found, err := client.FetchProfilesByPubkeys(ctx, []string{key})
		if len(found) != 0 || err != nil {
			t.Fatalf("complete scoped miss: %v, %v", found, err)
		}
	}
	lookup(a, b, c)
	lookup(b, a, c)
	if aCalls.Load() != 1 || bCalls.Load() != 1 || cCalls.Load() != 0 {
		t.Fatal("reordering covered relays caused cache churn")
	}
	// The unrelated destination at the end is caller-invisible at this fanout.
	lookup(a, b)
	if aCalls.Load() != 1 || bCalls.Load() != 1 {
		t.Fatal("removing an unselected destination caused cache churn")
	}
	lookup(a, c, b)
	lookup(a, b, c)
	if aCalls.Load() != 3 || bCalls.Load() != 2 || cCalls.Load() != 1 {
		t.Fatalf("network calls after A→B→A = %d/%d/%d", aCalls.Load(), bCalls.Load(), cCalls.Load())
	}
}

func TestProfileCacheRejectsSupersededAndInvalidatedPublication(t *testing.T) {
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
	a, b := "wss://a.example", "wss://b.example"
	key := strings.Repeat("a", 64)
	client := NewSplitClient(Config{EventURLs: []string{a}, Timeout: time.Second, MaxFanout: 1})
	scopeA := client.profileScope(client.profileSelection(ctx, []string{a}, true))
	flightA := profileFlightKey{pubkey: key, scope: scopeA}
	publish := func(batch *profileBatch) {
		t.Helper()
		client.completeProfileBatch(ctx, []string{key}, batch, scopeA, true, nil, nil)
		if _, cached := client.profiles.misses[key]; cached {
			t.Fatal("published a stale profile negative")
		}
	}
	batch := &profileBatch{done: make(chan struct{}), waiters: 1}
	client.profiles.pending[flightA] = batch
	client.profiles.batches++
	client.SetRegistryRelays([]string{b}, nil, 1)
	publish(batch)

	// A completes after A→B→A and a successful refresh for this key.
	client.SetRegistryRelays([]string{a}, nil, 1)
	batch = &profileBatch{done: make(chan struct{}), waiters: 1}
	client.profiles.pending[flightA] = batch
	client.profiles.batches++
	client.invalidateProfileNegatives(key)
	publish(batch)

	// A new owner of the same flight key must not be deleted or overwritten.
	batch = &profileBatch{done: make(chan struct{}), waiters: 1}
	replacement := &profileBatch{done: make(chan struct{}), waiters: 1}
	client.profiles.pending[flightA] = replacement
	client.profiles.batches += 2
	publish(batch)
	if client.profiles.pending[flightA] != replacement {
		t.Fatal("stale completion removed the replacement flight")
	}
}

func TestProfileLookupReprobesAllCoolingRelays(t *testing.T) {
	var contacts atomic.Int32
	empty := func(conn *websocket.Conn, sub string, _ []string) {
		contacts.Add(1)
		_ = conn.WriteJSON([]any{"EOSE", sub})
	}
	a, b := profileLookupRelay(t, empty), profileLookupRelay(t, empty)
	client := NewClient([]string{a, b}, time.Second, 2)
	client.markDialFailure(a)
	client.markDialFailure(b)
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "http_client")
	for range 2 {
		if _, err := client.FetchProfilesByPubkeys(ctx, []string{strings.Repeat("a", 64)}); err != nil {
			t.Fatal(err)
		}
	}
	if contacts.Load() != 2 {
		t.Fatalf("shared completed reprobe should contact each relay once, got %d", contacts.Load())
	}
}

func TestProfileFilterLimitCannotProveAnotherAuthorMissing(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	var events []map[string]any
	for age := range 4 {
		events = append(events, buildSignedKind0Event(t, key, now-int64(age), "{}"))
	}
	pubkey := events[0]["pubkey"].(string)
	absent := strings.Repeat("a", 64)
	var contacts atomic.Int32
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, authors []string) {
		contacts.Add(1)
		if len(authors) == 2 {
			for _, event := range events {
				_ = conn.WriteJSON([]any{"EVENT", sub, event})
			}
		}
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "http_client")
	client := NewClient([]string{relay}, time.Second, 1)
	found, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey, absent})
	if len(found) != 1 || err != nil {
		t.Fatalf("partial success should still be returned: %v, %v", found, err)
	}
	if _, err := client.FetchProfilesByPubkeys(ctx, []string{absent}); err != nil {
		t.Fatal(err)
	}
	if contacts.Load() != 2 {
		t.Fatal("filter-limit completion was reused for an unobserved author")
	}
}

func TestProfileSummaryEvidenceRequiresTheCurrentCompletedScope(t *testing.T) {
	var aCalls atomic.Int32
	a := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		aCalls.Add(1)
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	b := profileLookupRelay(t, func(conn *websocket.Conn, _ string, _ []string) {
		_ = conn.WriteJSON([]any{"EOSE", "different-subscription"})
	})
	client := NewSplitClient(Config{EventURLs: []string{a, b}, Timeout: time.Second, MaxFanout: 1})
	ctx := readmodel.WithProfileMissEvidence(
		readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "nostrmash_web"))
	pubkeys := []string{strings.Repeat("a", 64)}
	for range 2 {
		if _, err := client.FetchProfilesByPubkeys(ctx, pubkeys); !errors.Is(err, readmodel.ErrProfileLookupCompletedMiss) {
			t.Fatalf("completed scope evidence: %v", err)
		}
	}
	if aCalls.Load() != 1 {
		t.Fatalf("expected one actual relay read, got %d", aCalls.Load())
	}
	client.SetRegistryRelays([]string{b}, nil, 1)
	if _, err := client.FetchProfilesByPubkeys(ctx, pubkeys); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("different scope should be incomplete, got %v", err)
	}
}

func TestExactSearchStatusKeepsOptionalAdmission(t *testing.T) {
	for _, tc := range []struct {
		entity  string
		surface readmodel.FallbackSurface
	}{
		{"event", readmodel.FallbackSearch},
		{"profile", readmodel.FallbackSearch},
		{"event", readmodel.FallbackSearchNotes},
		{"profile", readmodel.FallbackSearchProfiles},
	} {
		t.Run(string(tc.surface)+"/"+tc.entity, func(t *testing.T) {
			entity := tc.entity
			var calls atomic.Int32
			relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				if calls.Add(1) >= 3 {
					_ = conn.WriteJSON([]any{"EOSE", sub})
				}
			})
			client := NewSplitClient(Config{EventURLs: []string{relay}, ProfileURLs: []string{relay}, Bounded: true, Timeout: time.Second})
			keys := []string{strings.Repeat("a", 64)}
			fetch := func(ctx context.Context) error {
				if entity == "event" {
					_, err := client.FetchEventsByIDs(ctx, keys)
					return err
				}
				_, err := client.FetchProfilesByPubkeys(ctx, keys)
				return err
			}
			legacy := readmodel.WithFallbackSurface(t.Context(), tc.surface)
			exact := readmodel.WithExactSearchStatus(legacy)
			release, err := client.reserveLookup(legacy, entity)
			if err != nil {
				t.Fatal(err)
			}
			err = fetch(exact)
			release()
			if !errors.Is(err, readmodel.ErrFallbackLookupBusy) || calls.Load() != 0 {
				t.Fatalf("bypassed optional cap, err=%v calls=%d", err, calls.Load())
			}
			if err := fetch(legacy); err != nil {
				t.Fatalf("legacy result changed: %v", err)
			}
			if err := fetch(exact); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
				t.Fatalf("incomplete search: %v", err)
			}
			if err := fetch(exact); err != nil || calls.Load() != 3 {
				t.Fatalf("complete search: %v after %d calls", err, calls.Load())
			}
		})
	}
}
