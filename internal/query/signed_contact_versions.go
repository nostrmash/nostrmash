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
	var checked []signedContactVersion
	for _, known := range l.versions[author] {
		if known.newerThan(version) {
			checked = append(checked, known)
			if len(checked) == readmodel.MaxContactLookupFrames {
				break
			}
		}
	}
	l.mu.Unlock()
	if len(checked) == 0 {
		return nil
	}

	ids := make([]string, len(checked))
	createdAt := make([]int64, len(checked))
	for i, known := range checked {
		ids[i], createdAt[i] = known.id, known.createdAt
	}
	deleted, err := guard.DeletedContactVersions(ctx, author, ids, createdAt)
	if err != nil {
		return err
	}
	deletedIDs := make(map[string]struct{}, len(deleted))
	for _, id := range deleted {
		deletedIDs[id] = struct{}{}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	for _, known := range checked {
		if _, ok := deletedIDs[known.id]; ok {
			l.forgetVersionLocked(author, known)
		}
	}
	l.pruneVersionsLocked(author, signedContactVersion{}, time.Now().Unix())
	if l.hasNewerVersionLocked(author, version) {
		// Unchecked or newly observed versions keep the response unresolved.
		// Subsequent reads can reconcile another page without an open loop.
		return readmodel.ErrFallbackLookupIncomplete
	}
	return nil
}

func (l *signedContactLookup) hasNewerVersionLocked(author string, version signedContactVersion) bool {
	now := time.Now().Unix()
	for _, known := range l.versions[author] {
		if !known.expired(now) && known.newerThan(version) {
			return true
		}
	}
	return false
}
