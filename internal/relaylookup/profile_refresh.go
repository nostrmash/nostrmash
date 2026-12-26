package relaylookup

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	profileRefreshMetadataAge = 30 * 24 * time.Hour
	profileRefreshInterval    = 5 * time.Second
	profileRefreshKeyCooldown = 10 * time.Minute
	profileRefreshMaxKeys     = 4096
	profileRefreshWriteBudget = 3 * time.Second
)

type profileRefresh struct {
	ctx     context.Context
	relays  []string
	persist func(context.Context, readmodel.ObservedProfile) error

	mu     sync.Mutex
	busy   bool
	next   time.Time
	recent map[string]time.Time
}

// EnableProfileRefresh attaches the guarded writer before the client starts
// serving requests. Secondary relays are considered only for background refresh.
func (c *Client) EnableProfileRefresh(ctx context.Context, relays []string, persist func(context.Context, readmodel.ObservedProfile) error) {
	if c.optionalSlots == nil || persist == nil {
		return
	}
	c.refresh = &profileRefresh{
		ctx: ctx, relays: normalizeRelays(relays), persist: persist,
		recent: make(map[string]time.Time),
	}
}

func (c *Client) maybeRefreshProfile(key string, current readmodel.ObservedProfile, queried []string) {
	refresh := c.refresh
	if refresh == nil || refresh.ctx.Err() != nil || len(queried) == 0 || len(key) != 64 {
		return
	}
	now := c.now()
	if current.MetadataEventID != "" && time.Unix(current.MetadataCreatedAt, 0).After(now.Add(-profileRefreshMetadataAge)) {
		return
	}
	var candidate string
	for _, url := range c.withoutCooledDownRelays(mergeRelayURLs(refresh.relays, c.profileLookupRelays())) {
		if !slices.Contains(queried, url) {
			candidate = url
			break
		}
	}
	if candidate == "" {
		return
	}

	refresh.mu.Lock()
	defer refresh.mu.Unlock()
	if refresh.busy || now.Before(refresh.next) || now.Before(refresh.recent[key]) {
		return
	}
	refresh.next = now.Add(profileRefreshInterval)
	ctx := readmodel.WithFallbackSurface(refresh.ctx, readmodel.FallbackProfileRefresh)
	release, err := c.reserveLookup(ctx, "profile")
	if err != nil {
		metrics.IncProfileRelayRefresh("rejected")
		return
	}
	if len(refresh.recent) >= profileRefreshMaxKeys {
		for victim := range refresh.recent {
			delete(refresh.recent, victim)
			break
		}
	}
	refresh.recent[key] = now.Add(profileRefreshKeyCooldown)
	refresh.busy = true
	go c.refreshProfile(ctx, key, candidate, current, release)
}

func (c *Client) refreshProfile(ctx context.Context, key, relay string, current readmodel.ObservedProfile, release func()) {
	refresh := c.refresh
	defer func() {
		refresh.mu.Lock()
		refresh.busy = false
		refresh.mu.Unlock()
	}()

	found, _, err := c.queryProfiles(ctx, []string{key}, c.selectRelayCoverage([]string{relay}, 1, ""))
	release()
	next, ok := found[key]
	switch {
	case !ok && err != nil:
		metrics.IncProfileRelayRefresh("relay_error")
	case !ok:
		metrics.IncProfileRelayRefresh("miss")
	case len(next.RelayObservations) == 0:
		metrics.IncProfileRelayRefresh("unattributed")
	case current.MetadataEventID != "" &&
		!newerMetadata(next.MetadataCreatedAt, next.MetadataEventID, current.MetadataCreatedAt, current.MetadataEventID):
		metrics.IncProfileRelayRefresh("unchanged")
	default:
		writeCtx, cancel := context.WithTimeout(ctx, profileRefreshWriteBudget)
		defer cancel()
		switch err := refresh.persist(writeCtx, next); {
		case err == nil:
			c.profiles.mu.Lock()
			c.invalidateProfileNegatives(key)
			c.profiles.mu.Unlock()
			if current.MetadataEventID == "" {
				metrics.IncProfileRelayRefresh("recovered")
			} else {
				metrics.IncProfileRelayRefresh("updated")
			}
		case errors.Is(err, readmodel.ErrLookupReadThrough), errors.Is(err, readmodel.ErrEventWithheld):
			metrics.IncProfileRelayRefresh("not_admitted")
		default:
			metrics.IncProfileRelayRefresh("write_error")
		}
	}
}
