package live

import (
	"container/list"
	"sync"
)

// dedupCache is an LRU of previously verified and committed event metadata.
type dedupCache struct {
	mu       sync.Mutex
	capacity int
	entries  map[string]*list.Element
	order    *list.List
}

type dedupEntry struct {
	id        string
	pubkey    string
	createdAt int64
	kind      int
	expiresAt *int64
}

func newDedupCache(capacity int) *dedupCache {
	if capacity <= 0 {
		return nil
	}
	return &dedupCache{
		capacity: capacity,
		entries:  make(map[string]*list.Element, capacity),
		order:    list.New(),
	}
}

// Get returns verified metadata recorded after a confirmed canonical write.
// A hit refreshes recency.
func (c *dedupCache) Get(id string) (dedupEntry, bool) {
	if c == nil {
		return dedupEntry{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, exists := c.entries[id]
	if !exists {
		return dedupEntry{}, false
	}
	c.order.MoveToFront(elem)
	return elem.Value.(dedupEntry), true
}

// Add records a verified, persisted event ID, evicting the least recently
// seen entry at capacity.
func (c *dedupCache) Add(entry dedupEntry) {
	if c == nil || entry.id == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, exists := c.entries[entry.id]; exists {
		c.order.MoveToFront(elem)
		elem.Value = entry
		return
	}
	if c.order.Len() >= c.capacity {
		oldest := c.order.Back()
		if oldest != nil {
			c.order.Remove(oldest)
			delete(c.entries, oldest.Value.(dedupEntry).id)
		}
	}
	c.entries[entry.id] = c.order.PushFront(entry)
}

// Remove discards stale committed-source metadata after the store reports
// that the event has expired from canonical storage.
func (c *dedupCache) Remove(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, exists := c.entries[id]; exists {
		c.order.Remove(elem)
		delete(c.entries, id)
	}
}

// Len returns the current entry count (test helper).
func (c *dedupCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}
