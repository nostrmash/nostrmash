package query

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The transport has one optional lookup slot. Keep one matching observation
// in flight and cap callers that independently verify the shared result.
const maxSignedContactWaiters = 16

type signedContactLookup struct {
	fetch    func(context.Context, string) (json.RawMessage, error)
	mu       sync.Mutex
	active   *signedContactObservation
	versions map[string]signedContactVersion
}

type signedContactObservation struct {
	author  string
	waiters int
	cancel  context.CancelFunc
	done    chan struct{}
	raw     json.RawMessage
	err     error
}

func newSignedContactLookup(fetch func(context.Context, string) (json.RawMessage, error)) *signedContactLookup {
	if fetch == nil {
		return nil
	}
	return &signedContactLookup{fetch: fetch, versions: make(map[string]signedContactVersion)}
}

func (l *signedContactLookup) observe(ctx context.Context, author string) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	active := l.active
	if active == nil {
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		active = &signedContactObservation{author: author, cancel: cancel, done: make(chan struct{})}
		l.active = active
		go l.finish(work, active)
	} else if active.author != author || active.waiters == 0 || active.waiters >= maxSignedContactWaiters {
		l.mu.Unlock()
		return nil, readmodel.ErrFallbackLookupBusy
	}
	active.waiters++
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		active.waiters--
		if active.waiters == 0 {
			active.cancel()
		}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-active.done:
		return active.raw, active.err
	}
}

func (l *signedContactLookup) finish(ctx context.Context, active *signedContactObservation) {
	defer active.cancel()
	active.raw, active.err = l.fetch(ctx, active.author)
	if len(active.raw) != 0 {
		evidence := validateObservedContact(active.raw, active.author)
		if evidence.Valid() {
			if err := l.retainVersion(active.author, contactVersion(evidence.Event), time.Now().Unix()); err != nil {
				active.raw, active.err = nil, err
			}
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active = nil
	close(active.done)
}
