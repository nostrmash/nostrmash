package query

import (
	"context"
	"slices"
	"strings"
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

// A full budget can contain non-expiring observations whose signed deletion
// has since been accepted. The single observation flight can reconcile one
// page before doing network I/O. Rotate through authors and versions so an
// unresolved author or full page does not pin the reconciliation cursor.
func (l *signedContactLookup) reserveVersionRoom(ctx context.Context, guard remoteContactCandidateGuard) error {
	l.mu.Lock()
	now := time.Now()
	if l.roomForVersionsLocked(now.Unix(), readmodel.MaxContactLookupFrames) {
		l.mu.Unlock()
		return nil
	}
	if guard == nil || now.Before(l.reconcileAfter) {
		l.mu.Unlock()
		return readmodel.ErrFallbackLookupBusy
	}
	l.reconcileAfter = now.Add(time.Second)
	author, page := l.nextVersionPageLocked()
	l.mu.Unlock()

	if len(page) == 0 {
		return readmodel.ErrFallbackLookupBusy
	}
	ids := make([]string, len(page))
	createdAt := make([]int64, len(page))
	for i, known := range page {
		ids[i], createdAt[i] = known.id, known.createdAt
	}
	deleted, err := guard.DeletedContactVersions(ctx, author, ids, createdAt)
	if err != nil {
		return readmodel.ErrFallbackLookupIncomplete
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, known := range page {
		if slices.Contains(deleted, known.id) {
			l.forgetVersionLocked(author, known)
		}
	}
	if !l.roomForVersionsLocked(time.Now().Unix(), readmodel.MaxContactLookupFrames) {
		return readmodel.ErrFallbackLookupBusy
	}
	return nil
}

func (l *signedContactLookup) nextVersionPageLocked() (string, []signedContactVersion) {
	var next, first string
	for author, versions := range l.versions {
		if first == "" || author < first {
			first = author
		}
		after := author > l.reconcileAuthor || author == l.reconcileAuthor &&
			slices.ContainsFunc(versions, func(v signedContactVersion) bool { return v.id > l.reconcileID })
		if after && (next == "" || author < next) {
			next = author
		}
	}
	if next == "" {
		next = first
		l.reconcileID = ""
	}
	var page []signedContactVersion
	for _, version := range l.versions[next] {
		if next != l.reconcileAuthor || version.id > l.reconcileID {
			page = append(page, version)
		}
	}
	slices.SortFunc(page, func(a, b signedContactVersion) int { return strings.Compare(a.id, b.id) })
	page = page[:min(len(page), readmodel.MaxContactLookupFrames)]
	if len(page) != 0 {
		l.reconcileAuthor, l.reconcileID = next, page[len(page)-1].id
	}
	return next, page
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
