package appapi

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const bridgeWindow = 5 * time.Second
const bridgeCapacity = 64

// A signed ID binds kind and tags. Remember only that fact for one subsequent
// exact lookup. Never store a body, a receipt, a negative result or a policy.
// All entries share one expiry, so later arrivals have less time for reuse.
type bridgeMarkers struct {
	mu      sync.Mutex
	key     [32]byte
	entries map[[32]byte]struct{}
	until   time.Time
}

func (m *bridgeMarkers) token(id string) [32]byte {
	mac := hmac.New(sha256.New, m.key[:])
	mac.Write([]byte(id))
	return [32]byte(mac.Sum(nil))
}

func (m *bridgeMarkers) forget() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = nil
	clear(m.key[:])
}

func directUnhinted(ctx context.Context, id string, kind readmodel.FallbackSurface) bool {
	_, hinted := readmodel.EventLookupHintFor(ctx, id)
	return !hinted && ctx.Err() == nil && len(id) == 64 && readmodel.FallbackSurfaceFrom(ctx) == kind && readmodel.DirectLookupCaller(ctx, "event") != ""
}

// Only the explicit bridge refusal on a direct summary can offer evidence.
// Revalidate the canonical signed marker before it crosses request boundaries.
func (m *bridgeMarkers) remember(ctx context.Context, id string, raw []byte) {
	if m == nil || !directUnhinted(ctx, id, readmodel.FallbackNoteSummary) {
		return
	}
	v := nostr.ParseAndValidate(raw, nostr.Options{})
	if !v.Valid() || v.Event.Kind != 1 || v.Event.ID != id || !nostr.ParseEventAttributes(id, v.Event.Tags).Bridged() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries == nil {
		if _, err := rand.Read(m.key[:]); err != nil {
			return
		}
		m.entries = make(map[[32]byte]struct{})
		m.until = time.Now().Add(bridgeWindow)
		time.AfterFunc(bridgeWindow, m.forget)
	}
	if len(m.entries) < bridgeCapacity && time.Now().Before(m.until) {
		m.entries[m.token(id)] = struct{}{}
	}
}

func (m *bridgeMarkers) take(ctx context.Context, id string) bool {
	if m == nil || !directUnhinted(ctx, id, readmodel.FallbackEventByID) {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) == 0 || !time.Now().Before(m.until) {
		return false
	}
	k := m.token(id)
	_, ok := m.entries[k]
	delete(m.entries, k)
	return ok
}

// This runs after the ordinary local miss. Only a fresh affirmative exclusion
// can withhold. A permissive response must continue through the full lookup.
func (r *noteRecovery) withBridgeRecheck(next func(context.Context, string) (json.RawMessage, error)) func(context.Context, string) (json.RawMessage, error) {
	return func(ctx context.Context, id string) (json.RawMessage, error) {
		if r.markers.take(ctx, id) {
			if err := r.bridgeDecision(ctx, "exact_bridge_recheck"); err != nil {
				return nil, err
			}
		}
		return next(ctx, id)
	}
}
