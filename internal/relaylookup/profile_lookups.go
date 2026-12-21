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
	done  chan struct{}
	found map[string]readmodel.ObservedProfile
	err   error
}

type profileLookups struct {
	mu      sync.Mutex
	pending map[string]*profileBatch
	misses  map[string]time.Time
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
	c.profiles.mu.Lock()
	now := c.now()
	for _, key := range pubkeys {
		if now.Before(c.profiles.misses[key]) {
			continue
		}
		if active := c.profiles.pending[key]; active != nil {
			wait[key] = active
			continue
		}
		wait[key], c.profiles.pending[key] = batch, batch
		owned = append(owned, key)
	}
	var release func()
	if len(owned) > 0 {
		// Optional admission stays under the lock so other callers can only
		// join admitted optional work. A direct lookup can wait for a slot
		// without blocking callers that are checking other profile keys.
		direct := c.directWaiters != nil && readmodel.DirectLookupCaller(ctx, "profile") != ""
		if direct {
			c.profiles.mu.Unlock()
		}
		release, batch.err = c.reserveLookup(ctx, "profile")
		if direct {
			c.profiles.mu.Lock()
		}
		if batch.err != nil {
			for _, key := range owned {
				delete(c.profiles.pending, key)
			}
			close(batch.done)
		}
	}
	c.profiles.mu.Unlock()
	metrics.ObserveProfileRelayReuse(len(pubkeys)-len(wait), len(wait)-len(owned))

	if release != nil {
		// Waiters can cancel independently. The owner's original budget and the
		// relay timeout still bound the shared network operation.
		deadline := sharedLookupDeadline(ctx, c.timeout)
		workCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
		go func() {
			defer cancel()
			c.finishProfileBatch(workCtx, owned, batch, release)
		}()
	}

	var firstErr error
	for key, active := range wait {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-active.done:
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

func sharedLookupDeadline(ctx context.Context, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if parent, ok := ctx.Deadline(); ok && parent.Before(deadline) {
		return parent
	}
	return deadline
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
	c.profiles.mu.Lock()
	batch.found, batch.err = found, err
	expires := c.now().Add(time.Minute)
	for _, key := range keys {
		delete(c.profiles.pending, key)
		_, hit := found[key]
		if hit || err != nil || ctx.Err() != nil || len(key) != 64 {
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
	c.profiles.mu.Unlock()

	if len(keys) == 1 && readmodel.DirectLookupCaller(ctx, "profile") != "" {
		c.maybeRefreshProfile(keys[0], found[keys[0]], page.relays)
		c.maybeEvaluateLookup(ctx, "profile", keys[0], relays, budget, false)
	}
	close(batch.done)
}
