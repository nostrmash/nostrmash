package query

import (
	"context"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Keep bounded process-local metadata for signed versions observed before
// local ingestion catches up. At capacity, decline an untracked remote read.
const maxSignedContactVersions = 4096

type signedContactVersion struct {
	id        string
	createdAt int64
	expiresAt int64
}

func contactVersion(event *nostr.Event) signedContactVersion {
	v := signedContactVersion{id: event.ID, createdAt: event.CreatedAt}
	if at := nostr.ParseEventAttributes(event.ID, event.Tags).ExpiresAt; at != nil {
		v.expiresAt = *at
	}
	return v
}

func (v signedContactVersion) newerThan(other signedContactVersion) bool {
	return other.id == "" || v.createdAt > other.createdAt || (v.createdAt == other.createdAt && v.id < other.id)
}

func (v signedContactVersion) expired(now int64) bool {
	return v.expiresAt != 0 && v.expiresAt <= now
}

func (l *signedContactLookup) retainVersion(author string, version signedContactVersion, now int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	current := l.versions[author]
	if !(current.expired(now) || version.newerThan(current)) {
		return nil
	}
	if current.id == "" && len(l.versions) == maxSignedContactVersions {
		for key, saved := range l.versions {
			if saved.expired(now) {
				delete(l.versions, key)
			}
		}
		if len(l.versions) == maxSignedContactVersions {
			return readmodel.ErrFallbackLookupBusy
		}
	}
	l.versions[author] = version
	return nil
}

func (l *signedContactLookup) checkVersion(ctx context.Context, guard remoteContactCandidateGuard, author string, version signedContactVersion, local bool) error {
	for {
		l.mu.Lock()
		known := l.versions[author]
		if known.expired(time.Now().Unix()) || (local && (version.id == known.id || version.newerThan(known))) {
			delete(l.versions, author)
			known = signedContactVersion{}
		}
		l.mu.Unlock()
		if known.id == "" || !known.newerThan(version) {
			return nil
		}
		deleted, err := guard.ContactVersionDeleted(ctx, author, known.id, known.createdAt)
		if err != nil {
			return err
		}
		if !deleted {
			return readmodel.ErrFallbackLookupIncomplete
		}
		l.mu.Lock()
		if l.versions[author] == known {
			delete(l.versions, author)
		}
		l.mu.Unlock()
	}
}
