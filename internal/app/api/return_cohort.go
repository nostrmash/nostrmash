package appapi

import (
	"container/list"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"hash/maphash"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

const returnWindow = 48 * time.Hour

// A process-local, ordered set. Keep only the minimal version / eligibility
// evidence, sealed to the actual subject so a hash collision cannot produce
// a false return. No keys, identifiers, event contents or join tokens leave
// the process. This state never participates in admission or serving.
type returnCohort struct {
	versioned    bool
	mu           sync.Mutex
	seed         maphash.Seed
	seal         cipher.AEAD
	limit        int
	sampleEvery  uint64
	sampleOffset uint64
	entries      map[uint64]*list.Element
	order        list.List
	record       func(string, string, string, int)
	now          func() time.Time
}

type returnEntry struct {
	key        uint64
	start      time.Time
	lane       string
	created    int64
	expiration int64
	proof      []byte
}

func newReturnCohort(limit int, every uint64) (*returnCohort, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &returnCohort{limit: limit, sampleEvery: every, seed: maphash.MakeSeed(), seal: aead,
		entries: make(map[uint64]*list.Element), record: metrics.RecordRecoverySample, now: time.Now}, nil
}

func (c *returnCohort) enroll(id, lane, proof string, created, expiry int64, size int) {
	k := maphash.String(c.seed, id)
	if k%c.sampleEvery != c.sampleOffset || len(proof) != 64 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.expire(now)
	if old := c.entries[k]; old != nil {
		prev := old.Value.(returnEntry)
		if prior, err := c.seal.Open(nil, nil, prev.proof, []byte(id)); err != nil {
			c.remove(old, "collision", now)
		} else if c.versioned && profileAhead(created, proof, prev.created, string(prior)) {
			c.remove(old, "superseded", now)
		} else {
			// Duplicate acknowledgements cannot renew or reset a sample.
			return
		}
	}
	if len(c.entries) >= c.limit {
		c.remove(c.order.Front(), "evicted", now)
	}
	e := returnEntry{key: k, start: now, lane: lane, created: created, expiration: expiry,
		proof: c.seal.Seal(nil, nil, []byte(proof), []byte(id))}
	c.entries[k] = c.order.PushBack(e)
	c.record(lane, "enrolled", "initial", size)
}

// Reserve one first real read, excluding work begun before acknowledgment.
// The caller runs bounded policy checks after releasing the queue lock.
func (c *returnCohort) take(id string, started time.Time) (returnEntry, string, bool) {
	if c == nil || started.IsZero() {
		return returnEntry{}, "", false
	}
	k := maphash.String(c.seed, id)
	if k%c.sampleEvery != c.sampleOffset {
		return returnEntry{}, "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.expire(now)
	node := c.entries[k]
	if node == nil {
		return returnEntry{}, "", false
	}
	e := node.Value.(returnEntry)
	if !started.After(e.start) {
		return returnEntry{}, "", false
	}
	plain, err := c.seal.Open(nil, nil, e.proof, []byte(id))
	if err != nil {
		c.remove(node, "collision", now)
		return returnEntry{}, "", false
	}
	c.order.Remove(node)
	delete(c.entries, k)
	return e, string(plain), true
}

func (c *returnCohort) finish(e returnEntry, result string, now time.Time) {
	age := "24h_48h"
	switch d := now.Sub(e.start); {
	case d < 30*time.Minute:
		age = "under_30m"
	case d < 6*time.Hour:
		age = "30m_6h"
	case d < 24*time.Hour:
		age = "6h_24h"
	}
	c.record(e.lane, result, age, 0)
}

func (c *returnCohort) remove(n *list.Element, result string, now time.Time) {
	e := c.order.Remove(n).(returnEntry)
	delete(c.entries, e.key)
	c.finish(e, result, now)
}

func (c *returnCohort) expire(now time.Time) {
	for n := c.order.Front(); n != nil; n = c.order.Front() {
		if now.Sub(n.Value.(returnEntry).start) < returnWindow {
			return
		}
		c.remove(n, "no_return", now)
	}
}

func (c *returnCohort) sweep(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			c.mu.Lock()
			for c.order.Len() > 0 {
				c.remove(c.order.Front(), "shutdown", c.now())
			}
			c.mu.Unlock()
			return
		case <-t.C:
			c.mu.Lock()
			c.expire(c.now())
			c.mu.Unlock()
		}
	}
}
