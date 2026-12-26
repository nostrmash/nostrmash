package relaylookup

import (
	"context"
	"errors"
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
	done    chan struct{}
	found   map[string]readmodel.ObservedProfile
	err     error
	cancel  context.CancelFunc
	waiters int
	drained bool
}

type profileLookups struct {
	mu      sync.Mutex
	pending map[string]*profileBatch
	misses  map[string]time.Time
	batches int
}

func newProfileLookups() profileLookups {
	return profileLookups{
		pending: make(map[string]*profileBatch),
		misses:  make(map[string]time.Time),
	}
}

// FetchProfilesByPubkeys is called after the local store and policy checks.
// Claim only unowned keys so overlapping requests keep the original relay batching.
func (c *Client) FetchProfilesByPubkeys(ctx context.Context, pubkeys []string) (map[string]readmodel.ObservedProfile, error) {
	found := make(map[string]readmodel.ObservedProfile)
	if !c.Enabled() {
		if c != nil && c.publicOnly && len(pubkeys) != 0 && readmodel.DirectLookupCaller(ctx, "profile") != "" {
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
	now := c.now()
	for _, key := range pubkeys {
		if now.Before(c.profiles.misses[key]) {
			continue
		}
		active := c.profiles.pending[key]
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
		c.startProfileBatch(ctx, owned, batch)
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
				(readmodel.DirectLookupCaller(ctx, "profile") != "" || !errors.Is(active.err, readmodel.ErrFallbackLookupIncomplete)) {
				firstErr = active.err
			}
		}
	}
	// Partial success is usable by the profile service.
	if len(found) > 0 {
		return found, nil
	}
	return found, firstErr
}

// A batch uses the configured relay budget while at least one request
// remains interested. Direct batches can wait for admission within the same
// bounded slot and waiter limits, independent of the first caller.
func (c *Client) startProfileBatch(ctx context.Context, keys []string, batch *profileBatch) {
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
		c.profiles.pending[key] = batch
	}
	c.profiles.batches++
	go func() {
		defer cancel()
		if direct {
			var err error
			release, err = c.reserveLookup(work, "profile")
			if err != nil {
				c.completeProfileBatch(work, keys, batch, nil, err)
				return
			}
		}
		c.finishProfileBatch(work, keys, batch, release)
	}()
}

func (c *Client) queryProfiles(ctx context.Context, pubkeys, relays []string, fanout int) (map[string]readmodel.ObservedProfile, relayPage, error) {
	targets := newLookupTargets(pubkeys, true)
	targets.freshSince = c.now().Add(-profileRefreshMetadataAge).Unix()
	page, err := c.queryRelayPages(ctx, "profile", relays, map[string]any{
		"kinds":   []int{0},
		"authors": pubkeys,
		"limit":   len(pubkeys) * 2,
	}, relayQueryOptions{targets: targets, fanout: fanout, freshness: profileFreshnessWindow, hedge: c.profileHedge})
	if err != nil {
		return nil, page, err
	}
	return targets.observedProfiles(), page, page.incompleteError()
}

func (c *Client) finishProfileBatch(ctx context.Context, keys []string, batch *profileBatch, release func()) {
	relays := c.profileLookupRelays()
	budget := lookupEvaluationBudget(ctx, c.timeout)
	found, page, err := c.queryProfiles(ctx, keys, relays, c.maxFanout)
	release()
	if ctx.Err() == nil && len(keys) == 1 && readmodel.DirectLookupCaller(ctx, "profile") != "" {
		c.maybeRefreshProfile(keys[0], found[keys[0]], page.relays)
		c.maybeEvaluateLookup(ctx, "profile", keys[0], relays, budget, false)
	}
	c.completeProfileBatch(ctx, keys, batch, found, err)
}

func (c *Client) completeProfileBatch(ctx context.Context, keys []string, batch *profileBatch,
	found map[string]readmodel.ObservedProfile, err error) {
	c.profiles.mu.Lock()
	defer c.profiles.mu.Unlock()
	batch.found, batch.err = found, err
	c.profiles.batches--
	expires := c.now().Add(time.Minute)
	for _, key := range keys {
		if c.profiles.pending[key] == batch {
			delete(c.profiles.pending, key)
		}
		_, hit := found[key]
		if hit || err != nil || ctx.Err() != nil || batch.waiters == 0 || len(key) != 64 {
			continue
		}
		if len(c.profiles.misses) >= maxProfileMisses {
			for victim := range c.profiles.misses {
				delete(c.profiles.misses, victim)
				break
			}
		}
		c.profiles.misses[key] = expires
	}
	close(batch.done)
}
