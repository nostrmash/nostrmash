package relaylookup

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestBoundedDirectLookupWaitsForCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewSplitClient(Config{Bounded: true, DirectWait: true})
		ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "http_client")
		held := make([]func(), cap(client.lookupSlots))
		for i := range held {
			release, err := client.reserveLookup(ctx, "event")
			if err != nil {
				t.Fatal(err)
			}
			held[i] = release
		}

		done := make(chan error, cap(client.directWaiters))
		for range cap(done) {
			go func() {
				release, err := client.reserveLookup(ctx, "event")
				if err == nil {
					release()
				}
				done <- err
			}()
		}
		synctest.Wait()
		if got := len(client.directWaiters); got != cap(done) {
			t.Errorf("queued %d direct lookups, want %d", got, cap(done))
		}
		if release, err := client.reserveLookup(ctx, "event"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
			if release != nil {
				release()
			}
			t.Errorf("a full waiting queue should reject new lookups: %v", err)
		}

		held[0]()
		for range cap(done) {
			if err := <-done; err != nil {
				t.Errorf("waiter did not acquire the released lookup slot: %v", err)
			}
		}
		release, err := client.reserveLookup(ctx, "event")
		if err != nil {
			held[1]()
			t.Fatal(err)
		}
		defer held[1]()
		defer release()

		start := time.Now()
		if release, err := client.reserveLookup(ctx, "event"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
			if release != nil {
				release()
			}
			t.Errorf("a lookup must be rejected when capacity stays full: %v", err)
		}
		if got := time.Since(start); got != directLookupSlotWait {
			t.Errorf("waited %s for capacity, want %s", got, directLookupSlotWait)
		}
	})
}

func TestBoundedFallbackReservesDirectCapacity(t *testing.T) {
	firstKey := strings.Repeat("a", 64)
	nextKey := strings.Repeat("b", 64)
	requests := make(chan []string, 4)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, keys []string) {
		requests <- keys
		<-release
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewSplitClient(Config{EventURLs: []string{relay}, Timeout: 4 * time.Second, Bounded: true})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	search := readmodel.WithFallbackSurface(ctx, readmodel.FallbackSearchProfiles)
	direct := readmodel.WithFallbackSurface(ctx, readmodel.FallbackProfileByPubkey)
	const rejected = "nostrmash_lookup_fallback_rejections_total"
	searchBefore := fallbackCounter(t, rejected, "profile", readmodel.FallbackSearchProfiles)
	directBefore := fallbackCounter(t, rejected, "profile", readmodel.FallbackProfileByPubkey)

	searchDone := make(chan error, 1)
	go func() {
		_, err := client.FetchProfilesByPubkeys(readmodel.WithFallbackSurface(search, readmodel.FallbackProfileByPubkey), []string{firstKey})
		searchDone <- err
	}()
	awaitRelayLookupRequest(t, ctx, requests)
	if _, err := client.FetchProfilesByPubkeys(search, []string{nextKey}); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("second search should be rejected while direct capacity is free: %v", err)
	}

	eventDone := make(chan error, 1)
	go func() {
		_, err := client.FetchEventsByIDs(readmodel.WithFallbackSurface(ctx, readmodel.FallbackEventByID), []string{nextKey})
		eventDone <- err
	}()
	awaitRelayLookupRequest(t, ctx, requests)
	if _, err := client.FetchProfilesByPubkeys(direct, []string{nextKey}); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("third concurrent lookup should be rejected: %v", err)
	}

	waiter, cancelWaiter := context.WithTimeout(direct, 30*time.Millisecond)
	defer cancelWaiter()
	if _, err := client.FetchProfilesByPubkeys(waiter, []string{firstKey}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a direct caller should share the admitted search for the same key: %v", err)
	}
	unblock()
	for _, result := range []<-chan error{searchDone, eventDone} {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.FetchProfilesByPubkeys(direct, []string{nextKey}); err != nil {
		t.Fatalf("a rejection must release capacity and leave the key retryable: %v", err)
	}
	if keys := awaitRelayLookupRequest(t, ctx, requests); len(keys) != 1 || keys[0] != nextKey {
		t.Fatalf("expected the direct retry at the relay, got %v", keys)
	}
	if got := fallbackCounter(t, rejected, "profile", readmodel.FallbackSearchProfiles) - searchBefore; got != 1 {
		t.Errorf("search rejections = %v, want 1", got)
	}
	if got := fallbackCounter(t, rejected, "profile", readmodel.FallbackProfileByPubkey) - directBefore; got != 1 {
		t.Errorf("direct rejections = %v, want 1", got)
	}
}

func TestFallbackCountsRelayTimeoutOnceAndPreservesPartialProfile(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	profile := buildSignedKind0Event(t, key, 1700000010, `{"name":"partial"}`)
	pubkey := profile["pubkey"].(string)
	partial := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		if err := conn.WriteJSON([]any{"EVENT", sub, profile}); err != nil {
			t.Error(err)
		}
		_, _, _ = conn.ReadMessage()
	})
	stalled := profileLookupRelay(t, func(conn *websocket.Conn, _ string, _ []string) {
		_, _, _ = conn.ReadMessage()
	})
	client := NewSplitClient(Config{ProfileURLs: []string{partial, stalled}, Timeout: 125 * time.Millisecond, Bounded: true})
	const timeouts = "nostrmash_lookup_fallback_timeouts_total"
	before := fallbackCounter(t, timeouts, "profile", readmodel.FallbackProfileByPubkey)
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "http_client")
	found, err := client.FetchProfilesByPubkeys(ctx, []string{pubkey})
	if err != nil || found[pubkey].MetadataEventID != profile["id"] {
		t.Fatalf("a partial signed result should survive relay timeouts: %v, %v", found, err)
	}
	if got := fallbackCounter(t, timeouts, "profile", readmodel.FallbackProfileByPubkey) - before; got != 1 {
		t.Errorf("one fanout timed out on two relays, got %v timeout observations", got)
	}
}

func awaitRelayLookupRequest(t *testing.T, ctx context.Context, requests <-chan []string) []string {
	t.Helper()
	select {
	case keys := <-requests:
		return keys
	case <-ctx.Done():
		t.Fatal("lookup did not reach the relay", ctx.Err())
		return nil
	}
}

func fallbackCounter(t *testing.T, name, entity string, surface readmodel.FallbackSurface) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range families[name].GetMetric() {
		var gotEntity, gotSurface string
		for _, label := range metric.GetLabel() {
			switch label.GetName() {
			case "entity":
				gotEntity = label.GetValue()
			case "surface":
				gotSurface = label.GetValue()
			}
		}
		if gotEntity == entity && gotSurface == string(surface) {
			return metric.GetCounter().GetValue()
		}
	}
	return 0
}

func TestThreeFallbackSlotsStillAllowOnlyOneOptionalLookup(t *testing.T) {
	client := NewSplitClient(Config{Bounded: true, LookupSlots: 3})
	direct := readmodel.WithFallbackSurface(t.Context(), readmodel.FallbackNoteSummary)
	enrichment := readmodel.WithNoteSummaryEnrichment(direct)

	releaseOptional, err := client.reserveLookup(enrichment, "profile")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseOptional()
	if release, err := client.reserveLookup(enrichment, "event"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		if release != nil {
			release()
		}
		t.Fatalf("second enrichment should be rejected, got %v", err)
	}
	for range 2 {
		release, err := client.reserveLookup(direct, "event")
		if err != nil {
			t.Fatalf("both foreground slots should be available: %v", err)
		}
		defer release()
	}
	if release, err := client.reserveLookup(direct, "event"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		if release != nil {
			release()
		}
		t.Fatalf("fourth lookup should be rejected, got %v", err)
	}
}
