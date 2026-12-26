package relaylookup

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	exactEventMissTTL   = 10 * time.Second
	maxExactEventMisses = 4096
)

type exactEventKey struct {
	id    string
	pool  string
	ready string
}

type exactEventLookup struct {
	done    chan struct{}
	found   map[string]readmodel.ObservedEvent
	err     error
	cancel  context.CancelFunc
	waiters int
}

type exactEventLookups struct {
	mu      sync.Mutex
	pending map[exactEventKey]*exactEventLookup
	misses  map[exactEventKey]time.Time
}

func newExactEventLookups() exactEventLookups {
	return exactEventLookups{
		pending: make(map[exactEventKey]*exactEventLookup),
		misses:  make(map[exactEventKey]time.Time),
	}
}

// Share verified relay observations. Visibility and admission still run in
// each caller, and the local store is always checked before this cache.
func (c *Client) fetchSharedExactEvent(ctx context.Context, id string, relays []string) (map[string]readmodel.ObservedEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	serving := relays
	if c.ranking != nil {
		serving = c.rankLookupRelays("event", relays, c.maxFanout)
	}
	key := exactEventKey{id: id, pool: strings.Join(serving, "\x00"), ready: strings.Join(c.readyRelays(serving), "\x00")}
	for {
		c.events.mu.Lock()
		if c.now().Before(c.events.misses[key]) {
			c.events.mu.Unlock()
			metrics.IncExactEventRelayReuse("cached_miss")
			observeWaiter("event", "negative_cache", false, nil, false)
			return nil, nil
		}
		active := c.events.pending[key]
		if active != nil && active.waiters == 0 {
			// A fully abandoned flight is releasing its slot. Never share
			// its canceled result or start a second flight in its place.
			c.events.mu.Unlock()
			select {
			case <-ctx.Done():
				observeWaiter("event", "draining", false, ctx.Err(), true)
				return nil, ctx.Err()
			case <-active.done:
			}
			continue
		}
		role := "leader"
		if active != nil {
			role = "follower"
			metrics.IncExactEventRelayReuse("shared_in_flight")
		} else if len(c.events.pending) < cap(c.lookupSlots)+cap(c.directWaiters) {
			work, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.timeout)
			active = &exactEventLookup{done: make(chan struct{}), cancel: cancel}
			c.events.pending[key] = active
			go c.finishExactEventLookup(work, key, active, relays, serving)
		}
		if active == nil {
			c.events.mu.Unlock()
			found, err := c.fetchObservedEvents(ctx, []string{id}, relays, serving)
			observeWaiter("event", "unshared", len(found) > 0, err, false)
			return found, err
		}
		active.waiters++
		c.events.mu.Unlock()
		return c.waitExactEventLookup(ctx, active, role)
	}
}

func (c *Client) finishExactEventLookup(ctx context.Context, key exactEventKey, active *exactEventLookup, relays, serving []string) {
	defer active.cancel()
	active.found, active.err = c.fetchObservedEvents(ctx, []string{key.id}, relays, serving)
	ready := strings.Join(c.readyRelays(serving), "\x00")
	c.events.mu.Lock()
	defer c.events.mu.Unlock()
	delete(c.events.pending, key)
	if active.waiters > 0 && active.err == nil && len(active.found) == 0 && ctx.Err() == nil && ready == key.ready {
		if len(c.events.misses) >= maxExactEventMisses {
			for victim := range c.events.misses {
				delete(c.events.misses, victim)
				break
			}
		}
		c.events.misses[key] = c.now().Add(exactEventMissTTL)
	}
	close(active.done)
}

func (c *Client) waitExactEventLookup(ctx context.Context, active *exactEventLookup, role string) (map[string]readmodel.ObservedEvent, error) {
	defer func() {
		c.events.mu.Lock()
		defer c.events.mu.Unlock()
		active.waiters--
		if active.waiters == 0 {
			active.cancel()
		}
	}()
	select {
	case <-ctx.Done():
		observeWaiter("event", role, false, ctx.Err(), true)
		return nil, ctx.Err()
	case <-active.done:
		observeWaiter("event", role, len(active.found) > 0, active.err, false)
		return active.found, active.err
	}
}
