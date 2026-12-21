package relaylookup

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const maxProfileMisses = 4096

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
		// Reserve before making this batch visible to other callers. A
		// direct lookup can share admitted work from search without
		// inheriting a rejection from the optional slot limit.
		release, batch.err = c.reserveLookup(ctx, "profile")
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
		deadline := profileLookupDeadline(ctx, c.timeout)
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

func profileLookupDeadline(ctx context.Context, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if parent, ok := ctx.Deadline(); ok && parent.Before(deadline) {
		return parent
	}
	return deadline
}

func (c *Client) finishProfileBatch(ctx context.Context, keys []string, batch *profileBatch, release func()) {
	found, err := c.fetchProfileBatch(ctx, keys)
	release()
	c.profiles.mu.Lock()
	defer c.profiles.mu.Unlock()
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
	close(batch.done)
}
