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
	fetch        func(context.Context, string) (json.RawMessage, error)
	mu           sync.Mutex
	active       *signedContactObservation
	versions     map[string][]signedContactVersion
	versionCount int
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
	return &signedContactLookup{fetch: fetch, versions: make(map[string][]signedContactVersion)}
}

func (l *signedContactLookup) observe(ctx context.Context, author string, guard remoteContactCandidateGuard) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	active := l.active
	if active == nil {
		if !l.roomForVersionLocked(time.Now().Unix()) {
			l.mu.Unlock()
			return nil, readmodel.ErrFallbackLookupBusy
		}
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		active = &signedContactObservation{author: author, cancel: cancel, done: make(chan struct{})}
		l.active = active
		go l.finish(work, active, guard)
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

func (l *signedContactLookup) finish(ctx context.Context, active *signedContactObservation, guard remoteContactCandidateGuard) {
	defer active.cancel()
	active.raw, active.err = l.fetch(ctx, active.author)
	if guard != nil && len(active.raw) != 0 {
		evidence := validateObservedContact(active.raw, active.author)
		if evidence.Valid() {
			version := contactVersion(evidence.Event)
			l.mu.Lock()
			retained := l.retainVersionLocked(active.author, version, time.Now().Unix())
			l.mu.Unlock()
			if retained != nil {
				active.raw, active.err = nil, retained
			} else {
				deleted, err := guard.ContactVersionDeleted(ctx, active.author, version.id, version.createdAt)
				switch {
				case err != nil:
					// The observation remains a fence while its deletion is unverified.
					active.raw, active.err = nil, readmodel.ErrFallbackLookupIncomplete
				case deleted || version.expired(time.Now().Unix()):
					l.mu.Lock()
					l.forgetVersionLocked(active.author, version)
					l.mu.Unlock()
					active.raw, active.err = nil, readmodel.ErrFallbackLookupIncomplete
				default:
					if err := l.checkVersion(ctx, guard, active.author, version, false); err != nil {
						active.raw, active.err = nil, err
					}
				}
			}
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active = nil
	close(active.done)
}
