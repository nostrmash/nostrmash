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
	fetch           func(context.Context, string) ([]json.RawMessage, error)
	mu              sync.Mutex
	active          *signedContactObservation
	versions        map[string][]signedContactVersion
	versionCount    int
	reconcileAfter  time.Time
	reconcileAuthor string
	reconcileID     string
}

type signedContactObservation struct {
	author  string
	waiters int
	cancel  context.CancelFunc
	done    chan struct{}
	raw     json.RawMessage
	err     error
}

func newSignedContactLookup(fetch func(context.Context, string) ([]json.RawMessage, error)) *signedContactLookup {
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
		if l.versionCount+readmodel.MaxContactLookupFrames > maxSignedContactVersions &&
			time.Now().Before(l.reconcileAfter) {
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
	active.raw, active.err = l.resolve(ctx, active.author, guard)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active = nil
	close(active.done)
}

func (l *signedContactLookup) resolve(ctx context.Context, author string, guard remoteContactCandidateGuard) (json.RawMessage, error) {
	if err := l.reserveVersionRoom(ctx, guard); err != nil {
		return nil, err
	}
	payloads, err := l.fetch(ctx, author)
	if len(payloads) > readmodel.MaxContactLookupFrames {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	seen := make(map[signedContactVersion]struct{}, len(payloads))
	var newest signedContactVersion
	var raw json.RawMessage
	for _, payload := range payloads {
		candidate := validateObservedContact(payload, author)
		if !candidate.Valid() {
			if err == nil {
				err = readmodel.ErrFallbackLookupIncomplete
			}
			continue
		}
		version := contactVersion(candidate.Event)
		seen[version] = struct{}{}
		if version.newerThan(newest) {
			newest, raw = version, candidate.RawJSON
		}
	}
	if len(seen) == 0 || guard == nil {
		return raw, err
	}

	// One flight owns the reserved version capacity. Publish its evidence
	// together before checking deletion or waking any of the shared readers.
	l.mu.Lock()
	now := time.Now().Unix()
	for version := range seen {
		if !version.expired(now) {
			if retained := l.retainVersionLocked(author, version, now); retained != nil {
				l.mu.Unlock()
				return nil, retained
			}
		}
	}
	l.mu.Unlock()

	deleted, guardErr := guard.ContactVersionDeleted(ctx, author, newest.id, newest.createdAt)
	if guardErr != nil {
		// The observation remains a fence while its deletion is unverified.
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	if deleted || newest.expired(time.Now().Unix()) {
		l.mu.Lock()
		l.forgetVersionLocked(author, newest)
		l.mu.Unlock()
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	if guardErr := l.checkVersion(ctx, guard, author, newest, false); guardErr != nil {
		return nil, guardErr
	}
	return raw, err
}
