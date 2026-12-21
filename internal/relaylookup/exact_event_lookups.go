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
	id   string
	pool string
}

type exactEventLookup struct {
	done  chan struct{}
	found map[string]readmodel.ObservedEvent
	err   error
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
	key := exactEventKey{id: id, pool: strings.Join(serving, "\x00")}
	c.events.mu.Lock()
	if c.now().Before(c.events.misses[key]) {
		c.events.mu.Unlock()
		metrics.IncExactEventRelayReuse("cached_miss")
		return nil, nil
	}
	active := c.events.pending[key]
	if active != nil {
		metrics.IncExactEventRelayReuse("shared_in_flight")
	} else if len(c.events.pending) < cap(c.lookupSlots)+cap(c.directWaiters) {
		active = &exactEventLookup{done: make(chan struct{})}
		c.events.pending[key] = active
		deadline := sharedLookupDeadline(ctx, c.timeout)
		work, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
		go func() {
			defer cancel()
			active.found, active.err = c.fetchObservedEvents(work, []string{id}, relays, serving)
			c.events.mu.Lock()
			defer c.events.mu.Unlock()
			delete(c.events.pending, key)
			if active.err == nil && len(active.found) == 0 && work.Err() == nil {
				if len(c.events.misses) >= maxExactEventMisses {
					for victim := range c.events.misses {
						delete(c.events.misses, victim)
						break
					}
				}
				c.events.misses[key] = c.now().Add(exactEventMissTTL)
			}
			close(active.done)
		}()
	}
	c.events.mu.Unlock()

	if active == nil {
		return c.fetchObservedEvents(ctx, []string{id}, relays, serving)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-active.done:
		return active.found, active.err
	}
}
