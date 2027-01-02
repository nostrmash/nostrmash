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

// A previously observed lower version can still be current if a newer
// version is later deleted. Track distinct observations under one shared bound.
func (l *signedContactLookup) roomForVersionsLocked(now int64, count int) bool {
	if l.versionCount+count <= maxSignedContactVersions {
		return true
	}
	for author := range l.versions {
		l.pruneVersionsLocked(author, signedContactVersion{}, now)
	}
	return l.versionCount+count <= maxSignedContactVersions
}

func (l *signedContactLookup) retainVersionLocked(author string, version signedContactVersion, now int64) error {
	if version.expired(now) {
		return readmodel.ErrFallbackLookupIncomplete
	}
	for _, current := range l.versions[author] {
		if current == version {
			return nil
		}
	}
	if !l.roomForVersionsLocked(now, 1) {
		return readmodel.ErrFallbackLookupBusy
	}
	l.versions[author] = append(l.versions[author], version)
	l.versionCount++
	return nil
}

func (l *signedContactLookup) pruneVersionsLocked(author string, removed signedContactVersion, now int64) {
	prior := l.versions[author]
	retained := prior[:0]
	for _, current := range prior {
		if current != removed && !current.expired(now) {
			retained = append(retained, current)
		}
	}
	l.versionCount -= len(prior) - len(retained)
	clear(prior[len(retained):])
	if len(retained) == 0 {
		delete(l.versions, author)
	} else {
		l.versions[author] = retained
	}
}

func (l *signedContactLookup) forgetVersionLocked(author string, removed signedContactVersion) {
	l.pruneVersionsLocked(author, removed, time.Now().Unix())
}

func (l *signedContactLookup) checkVersion(ctx context.Context, guard remoteContactCandidateGuard, author string, version signedContactVersion, local bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		l.mu.Lock()
		now := time.Now().Unix()
		if version.expired(now) {
			l.mu.Unlock()
			return readmodel.ErrFallbackLookupIncomplete
		}
		var canonical signedContactVersion
		if local {
			// The database now owns this exact observation. Keep any other
			// observed version until its own expiry or deletion is established.
			canonical = version
		}
		l.pruneVersionsLocked(author, canonical, now)
		var newest signedContactVersion
		for _, known := range l.versions[author] {
			if known.newerThan(newest) {
				newest = known
			}
		}
		if newest.id == "" || !newest.newerThan(version) {
			l.mu.Unlock()
			return nil
		}
		l.mu.Unlock()
		deleted, err := guard.ContactVersionDeleted(ctx, author, newest.id, newest.createdAt)
		if err != nil {
			return err
		}
		if !deleted {
			return readmodel.ErrFallbackLookupIncomplete
		}
		l.mu.Lock()
		l.forgetVersionLocked(author, newest)
		l.mu.Unlock()
	}
}
