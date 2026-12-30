package relaylookup

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	maxProfileMisses       = 4096
	profileFreshnessWindow = 200 * time.Millisecond
	profileHedgeDelay      = 250 * time.Millisecond
)

type profileBatch struct {
	done        chan struct{}
	found       map[string]readmodel.ObservedProfile
	err         error
	cancel      context.CancelFunc
	waiters     int
	drained     bool
	invalidated map[string]struct{}
}

type profileScope struct {
	required   string
	selected   string
	hedgeSpare string
}

type profileFlightKey struct {
	pubkey string
	scope  profileScope
}

type profileNegative struct {
	scope profileScope
	until time.Time
}

type profileLookups struct {
	mu      sync.Mutex
	pending map[profileFlightKey]*profileBatch
	misses  map[string]profileNegative
	batches int
}

func newProfileLookups() profileLookups {
	return profileLookups{
		pending: make(map[profileFlightKey]*profileBatch),
		misses:  make(map[string]profileNegative),
	}
}

func (c *Client) profileSelection(ctx context.Context, relays []string, single bool) relaySelection {
	if single && c.ranking != nil && !c.profileHedge && readmodel.DirectLookupCaller(ctx, "profile") != "" {
		relays = c.rankLookupRelays("profile", relays, c.maxFanout)
	}
	return c.selectRelayCoverage(relays, c.maxFanout, "")
}

func (c *Client) profileScope(selection relaySelection) profileScope {
	orderedKey := func(relays []string) string {
		sorted := slices.Clone(relays)
		slices.Sort(sorted)
		return strings.Join(sorted, "\x00")
	}
	scope := profileScope{
		required: orderedKey(selection.required),
		selected: orderedKey(selection.selected),
	}
	if c.profileHedge && len(selection.selected) == 3 {
		scope.hedgeSpare = selection.selected[2]
	}
	return scope
}

// invalidateProfileNegatives is called with profiles.mu held. A refresh or
// another scope can find newer metadata while an older miss is still in flight.
func (c *Client) invalidateProfileNegatives(pubkey string) {
	delete(c.profiles.misses, pubkey)
	for key, batch := range c.profiles.pending {
		if key.pubkey == pubkey {
			if batch.invalidated == nil {
				batch.invalidated = make(map[string]struct{})
			}
			batch.invalidated[pubkey] = struct{}{}
		}
	}
}

// FetchProfilesByPubkeys is called after the local store and policy checks.
// Claim only unowned keys so overlapping requests keep the original relay batching.
func (c *Client) FetchProfilesByPubkeys(ctx context.Context, pubkeys []string) (map[string]readmodel.ObservedProfile, error) {
	found := make(map[string]readmodel.ObservedProfile)
	if !c.Enabled() {
		if c != nil && c.publicOnly && len(pubkeys) != 0 && (readmodel.DirectLookupCaller(ctx, "profile") != "" || readmodel.WantsExactSearchStatus(ctx)) {
			return found, readmodel.ErrFallbackLookupIncomplete
		}
		return found, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pubkeys = normalizeStrings(pubkeys)
	batch := &profileBatch{done: make(chan struct{})}
	owned := make([]string, 0, len(pubkeys))
	wait := make(map[string]*profileBatch, len(pubkeys))
	joined := make(map[*profileBatch]struct{})
	c.profiles.mu.Lock()
	relays := c.profileLookupRelays()
	single := len(pubkeys) == 1
	selection := c.profileSelection(ctx, relays, single)
	scope := c.profileScope(selection)
	now := c.now()
	for _, key := range pubkeys {
		if miss := c.profiles.misses[key]; miss.scope == scope && now.Before(miss.until) {
			continue
		}
		active := c.profiles.pending[profileFlightKey{pubkey: key, scope: scope}]
		if active == nil || active.drained {
			active = batch
			owned = append(owned, key)
		}
		wait[key] = active
		joined[active] = struct{}{}
	}
	for active := range joined {
		active.waiters++
	}
	if len(owned) > 0 {
		c.startProfileBatch(ctx, owned, batch, relays, selection, scope, single)
	}
	c.profiles.mu.Unlock()
	defer func() {
		c.profiles.mu.Lock()
		defer c.profiles.mu.Unlock()
		for active := range joined {
			active.waiters--
			if active.waiters == 0 && active.cancel != nil {
				active.drained = true
				active.cancel()
			}
		}
	}()
	metrics.ObserveProfileRelayReuse(len(pubkeys)-len(wait), len(wait)-len(owned))

	// Record a single-key direct wait only. Optional enrichment and mixed
	// batch returns have a different contract and a different denominator.
	role := ""
	if len(pubkeys) == 1 && readmodel.DirectLookupCaller(ctx, "profile") != "" {
		switch {
		case len(wait) == 0:
			observeWaiter("profile", "negative_cache", false, nil, false)
		case len(owned) == 1:
			role = "leader"
		default:
			role = "follower"
		}
	}
	var firstErr error
	for key, active := range wait {
		select {
		case <-ctx.Done():
			if role != "" {
				observeWaiter("profile", role, false, ctx.Err(), true)
			}
			return nil, ctx.Err()
		case <-active.done:
			if role != "" {
				_, hit := active.found[key]
				observeWaiter("profile", role, hit, active.err, false)
			}
			if p, ok := active.found[key]; ok {
				found[key] = p
			}
			if firstErr == nil &&
				(readmodel.DirectLookupCaller(ctx, "profile") != "" || readmodel.WantsExactSearchStatus(ctx) || !errors.Is(active.err, readmodel.ErrFallbackLookupIncomplete)) {
				firstErr = active.err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Partial success is usable by the profile service.
	if len(found) > 0 {
		return found, nil
	}
	if firstErr == nil && single && isLookupKey(pubkeys[0]) && readmodel.WantsProfileMissEvidence(ctx) {
		// Expose this provenance only if the scope remains equivalent.
		c.profiles.mu.Lock()
		current := c.profileSelection(ctx, c.profileLookupRelays(), true)
		miss := c.profiles.misses[pubkeys[0]]
		proven := scope == c.profileScope(current) && scope == miss.scope && c.now().Before(miss.until)
		c.profiles.mu.Unlock()
		if proven {
			return found, readmodel.ErrProfileLookupCompletedMiss
		}
	}
	return found, firstErr
}

// A batch uses the configured relay budget while at least one request
// remains interested. Direct batches can wait for admission within the same
// bounded slot and waiter limits, independent of the first caller.
func (c *Client) startProfileBatch(ctx context.Context, keys []string, batch *profileBatch,
	relays []string, selection relaySelection, scope profileScope, single bool) {
	if c.lookupSlots != nil && c.profiles.batches >= cap(c.lookupSlots)+cap(c.directWaiters) {
		batch.err = readmodel.ErrFallbackLookupBusy
		close(batch.done)
		metrics.IncLookupFallbackRejection("profile", string(readmodel.FallbackSurfaceFrom(ctx)))
		metrics.RecordProfileBatchRefusal(lookupLane(readmodel.FallbackSurfaceFrom(ctx).Optional(), readmodel.DirectLookupCaller(ctx, "profile") != ""))
		return
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.timeout)
	batch.cancel = cancel
	direct := readmodel.DirectLookupCaller(ctx, "profile") != ""
	var release func()
	if !direct {
		// Best-effort callers must acquire capacity before their work can
		// be shared with a primary profile request.
		release, batch.err = c.reserveLookup(ctx, "profile")
		if batch.err != nil {
			cancel()
			close(batch.done)
			return
		}
	}
	for _, key := range keys {
		c.profiles.pending[profileFlightKey{pubkey: key, scope: scope}] = batch
	}
	c.profiles.batches++
	go func() {
		defer cancel()
		if direct {
			var err error
			release, err = c.reserveLookup(work, "profile")
			if err != nil {
				c.completeProfileBatch(work, keys, batch, scope, single, nil, err)
				return
			}
		}
		c.finishProfileBatch(work, keys, batch, release, relays, selection, scope, single)
	}()
}

func (c *Client) queryProfiles(ctx context.Context, pubkeys []string, selection relaySelection) (map[string]readmodel.ObservedProfile, relayPage, error) {
	targets := newLookupTargets(pubkeys, true)
	targets.freshSince = c.now().Add(-profileRefreshMetadataAge).Unix()
	page, err := c.querySelectedRelayPages(ctx, "profile", map[string]any{
		"kinds":   []int{0},
		"authors": pubkeys,
		"limit":   len(pubkeys) * 2,
	}, relayQueryOptions{targets: targets, freshness: profileFreshnessWindow, hedge: c.profileHedge}, selection)
	if err != nil {
		return nil, page, err
	}
	return targets.observedProfiles(), page, page.incompleteError()
}

func (c *Client) finishProfileBatch(ctx context.Context, keys []string, batch *profileBatch, release func(),
	relays []string, selection relaySelection, scope profileScope, single bool) {
	budget := lookupEvaluationBudget(ctx, c.timeout)
	if !slices.Equal(relayPrefix(relays, c.maxFanout), selection.required) {
		metrics.IncLookupRelayEvaluation("profile", "selected")
	}
	found, page, err := c.queryProfiles(ctx, keys, selection)
	release()
	if ctx.Err() == nil && len(keys) == 1 && readmodel.DirectLookupCaller(ctx, "profile") != "" {
		c.maybeRefreshProfile(keys[0], found[keys[0]], page.relays)
		c.maybeEvaluateLookup(ctx, "profile", keys[0], relays, budget, false)
	}
	c.completeProfileBatch(ctx, keys, batch, scope, single, found, err)
}

func (c *Client) completeProfileBatch(ctx context.Context, keys []string, batch *profileBatch,
	scope profileScope, single bool, found map[string]readmodel.ObservedProfile, err error) {
	c.profiles.mu.Lock()
	defer c.profiles.mu.Unlock()
	batch.found, batch.err = found, err
	c.profiles.batches--
	cacheable := err == nil && ctx.Err() == nil && batch.waiters > 0
	if cacheable {
		current := c.profileSelection(ctx, c.profileLookupRelays(), single)
		cacheable = scope == c.profileScope(current)
	}
	for _, key := range keys {
		flight := profileFlightKey{pubkey: key, scope: scope}
		owned := c.profiles.pending[flight] == batch
		if owned {
			delete(c.profiles.pending, flight)
		}
		if _, hit := found[key]; hit {
			c.invalidateProfileNegatives(key)
			continue
		}
		_, invalidated := batch.invalidated[key]
		if !cacheable || !owned || invalidated || !isLookupKey(key) {
			continue
		}
		if _, exists := c.profiles.misses[key]; !exists && len(c.profiles.misses) >= maxProfileMisses {
			for victim := range c.profiles.misses {
				delete(c.profiles.misses, victim)
				break
			}
		}
		c.profiles.misses[key] = profileNegative{scope: scope, until: c.now().Add(time.Minute)}
	}
	close(batch.done)
}
