package appapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func markerFixture(t *testing.T, kind int, tags [][]string) (string, []byte) {
	t.Helper()
	raw := signedMarkerFixture(t, kind, time.Now().Unix(), tags)
	v := nostr.ParseAndValidate(raw, nostr.Options{})
	if !v.Valid() {
		t.Fatal(v.Err)
	}
	return v.Event.ID, raw
}

func TestMarkerRechecksActivePolicy(t *testing.T) {
	summary := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "unspecified")
	exact := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "unspecified")
	tags := [][]string{{"proxy", "external", "activitypub"}}
	id, raw := markerFixture(t, 1, tags)
	for _, tc := range []struct {
		name     string
		decision error
	}{
		{"still excluded", readmodel.ErrEventWithheld},
		{"writer replaced and exclusion disabled", nil},
		{"writer unavailable", readmodel.ErrBridgePolicyUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes int
			decision := readmodel.ErrEventWithheld
			r := &noteRecovery{markers: &bridgeMarkers{}, evidence: newNoteLookupEvidence(nil), checkBridge: func(context.Context) error { probes++; return decision }}
			body, err := r.admitPrimary(summary, store.GuardedNoteSource{ID: id}, tags, readmodel.ObservedEvent{RawJSON: raw})
			if len(body) != 0 || !errors.Is(err, readmodel.ErrEventWithheld) || probes != 1 {
				t.Fatalf("summary outcome %v, checks %d", err, probes)
			}
			decision = tc.decision
			relayErr := errors.New("ordinary fresh relay path")
			fetches := 0
			lookup := r.withBridgeRecheck(func(context.Context, string) (json.RawMessage, error) { fetches++; return nil, relayErr })
			body, err = lookup(exact, id)
			wantErr, wantFetch := tc.decision, 0
			if wantErr == nil {
				wantErr, wantFetch = relayErr, 1
			}
			if len(body) != 0 || !errors.Is(err, wantErr) || probes != 2 || fetches != wantFetch {
				t.Fatalf("exact outcome %v, checks %d, fetches %d", err, probes, fetches)
			}
			if _, err := lookup(exact, id); !errors.Is(err, relayErr) || probes != 2 || fetches != wantFetch+1 {
				t.Fatalf("replayed decision %v", err)
			}
		})
	}
}

func TestMarkerScope(t *testing.T) {
	m := &bridgeMarkers{}
	summary := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "unspecified")
	exact := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "unspecified")
	tags := [][]string{{"proxy", "external"}}
	id, raw := markerFixture(t, 1, tags)
	other, different := markerFixture(t, 1, tags)
	native, plain := markerFixture(t, 1, [][]string{})
	metadata, profile := markerFixture(t, 0, tags)
	m.remember(summary, native, plain)
	m.remember(summary, metadata, profile)
	m.remember(summary, id, different)
	m.remember(summary, id, []byte(strings.Replace(string(raw), "hello", "altered", 1)))
	m.remember(summary, id, []byte("invalid"))
	m.remember(exact, id, raw)
	hint := readmodel.EventLookupHint{ID: id, Author: "author"}
	m.remember(readmodel.WithEventLookupHint(summary, hint), id, raw)
	if m.take(exact, native) || m.take(exact, metadata) || m.take(exact, id) || m.take(exact, other) {
		t.Fatal("unverified marker")
	}
	m.remember(summary, id, raw)
	canceled, cancel := context.WithCancel(exact)
	cancel()
	if m.take(exact, other) || m.take(summary, id) || m.take(readmodel.WithNoteSummaryEnrichment(exact), id) || m.take(readmodel.WithEventLookupHint(exact, hint), id) || m.take(canceled, id) || m.take(readmodel.WithFallbackSurface(t.Context(), readmodel.FallbackEventByID), id) {
		t.Fatal("not eligible for recheck")
	}
	if !m.take(exact, id) {
		t.Fatal("lost original")
	}
}

func TestMarkerExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &bridgeMarkers{}
		summary := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "unspecified")
		exact := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "unspecified")
		id, raw := markerFixture(t, 1, [][]string{{"proxy", "external"}})
		m.remember(summary, id, raw)
		time.Sleep(bridgeWindow - time.Millisecond)
		m.remember(summary, id, raw)
		time.Sleep(time.Millisecond)
		if m.take(exact, id) {
			t.Fatal("extended by duplicate")
		}
		synctest.Wait()
		if m.entries != nil || m.key != [32]byte{} {
			t.Fatal("batch not cleared")
		}
		m.remember(summary, id, raw)
		if !m.take(exact, id) {
			t.Fatal("new batch")
		}
	})
}

func TestMarkerBoundsAndRaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &bridgeMarkers{}
		summary := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "unspecified")
		exact := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "unspecified")
		var id string
		for i := 0; i <= bridgeCapacity; i++ {
			key, raw := markerFixture(t, 1, [][]string{{"proxy", "external"}})
			m.remember(summary, key, raw)
			if i == 0 {
				id = key
			}
			if i == bridgeCapacity && m.take(exact, key) {
				t.Fatal("accepted overflow")
			}
		}
		if len(m.entries) != bridgeCapacity {
			t.Fatal(len(m.entries))
		}
		var n atomic.Int32
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				if m.take(exact, id) {
					n.Add(1)
				}
			})
		}
		wg.Wait()
		if n.Load() != 1 {
			t.Fatal(n.Load())
		}
	})
}
func signedMarkerFixture(t *testing.T, kind int, createdAt int64, tags [][]string) []byte {
	t.Helper()
	priv, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatalf("new private key: %v", err)
	}
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(priv.PubKey()))
	content := "hello"
	canonical, err := json.Marshal([]any{0, pubkey, createdAt, kind, tags, content})
	if err != nil {
		t.Fatalf("marshal canonical event: %v", err)
	}
	sum := sha256.Sum256(canonical)
	sig, err := schnorr.Sign(priv, sum[:])
	if err != nil {
		t.Fatalf("sign event: %v", err)
	}
	payload, err := json.Marshal(map[string]any{
		"id":         hex.EncodeToString(sum[:]),
		"pubkey":     pubkey,
		"created_at": createdAt,
		"kind":       kind,
		"tags":       tags,
		"content":    content,
		"sig":        hex.EncodeToString(sig.Serialize()),
	})
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return payload
}
