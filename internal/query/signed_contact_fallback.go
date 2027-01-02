package query

import (
	"context"
	"encoding/json"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type remoteContactCandidateGuard interface {
	RemoteContactCandidateAllowed(ctx context.Context, author, id string, createdAt int64) (bool, error)
	ContactVersionDeleted(ctx context.Context, author, id string, createdAt int64) (bool, error)
	DeletedContactVersions(ctx context.Context, author string, ids []string, createdAt []int64) ([]string, error)
}

// SignedContactList returns at most one original signed list. A configured
// fallback runs only after a clean local miss and never requests admission.
// The second return value indicates a result from remote observation.
func (s Service) SignedContactList(ctx context.Context, author string) ([]json.RawMessage, bool, error) {
	local, err := s.LocalContactList(ctx, author)
	if err != nil || s.contactListFallback == nil {
		return local, false, err
	}
	guard, ok := s.capabilities.replaceable.contact.(remoteContactCandidateGuard)
	if !ok {
		return nil, false, unsupportedCapabilityError("remote contact winner checks")
	}
	if len(local) != 0 {
		checked, err := s.contactListFallback.checkObservedContact(ctx, guard, author, validateObservedContact(local[0], author), true)
		return checked, false, err
	}
	raw, fetchErr := s.contactListFallback.observe(ctx, author, guard)
	// Compare a canonical write that completed during the network lookup
	// with the observed candidate before applying the current version fences.
	local, err = s.LocalContactList(ctx, author)
	if err != nil {
		return nil, false, err
	}
	var remote nostr.ValidationResult
	if len(raw) != 0 {
		remote = validateObservedContact(raw, author)
		if !remote.Valid() {
			fetchErr = readmodel.ErrFallbackLookupIncomplete
		}
	}
	if len(local) != 0 {
		current := validateObservedContact(local[0], author)
		if fetchErr != nil || !current.Valid() || !remote.Valid() ||
			current.Event.CreatedAt > remote.Event.CreatedAt ||
			(current.Event.CreatedAt == remote.Event.CreatedAt && current.Event.ID <= remote.Event.ID) {
			checked, err := s.contactListFallback.checkObservedContact(ctx, guard, author, current, true)
			return checked, false, err
		}
	}
	if fetchErr != nil {
		return nil, false, fetchErr
	}
	if !remote.Valid() {
		return nil, false, s.contactListFallback.checkVersion(ctx, guard, author, signedContactVersion{}, false)
	}
	checked, err := s.contactListFallback.checkObservedContact(ctx, guard, author, remote, false)
	return checked, len(checked) != 0, err
}

func validateObservedContact(raw json.RawMessage, author string) nostr.ValidationResult {
	validated := nostr.ValidateContactList(raw, nostr.Options{})
	if !validated.Valid() || validated.Event.Pubkey != author {
		return nostr.ValidationResult{}
	}
	if nostr.ParseEventAttributes(validated.Event.ID, validated.Event.Tags).Expired(time.Now().Unix()) {
		return nostr.ValidationResult{}
	}
	return validated
}

func (l *signedContactLookup) checkObservedContact(ctx context.Context, guard remoteContactCandidateGuard, author string, candidate nostr.ValidationResult, local bool) ([]json.RawMessage, error) {
	if !candidate.Valid() {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	event := candidate.Event
	version := contactVersion(event)
	if err := l.checkVersion(ctx, guard, author, version, local); err != nil {
		return nil, err
	}
	// Reconcile newer observations first. Deletion evidence that clears a
	// blocker can also delete this candidate, so validate it after the page.
	allowed, err := guard.RemoteContactCandidateAllowed(ctx, author, event.ID, event.CreatedAt)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !allowed || version.expired(time.Now().Unix()) || l.hasNewerVersionLocked(author, version) {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	return []json.RawMessage{candidate.RawJSON}, nil
}
