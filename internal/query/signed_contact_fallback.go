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
}

// SignedContactList returns at most one original signed list. A configured
// fallback runs only after a clean local miss and never requests admission.
func (s Service) SignedContactList(ctx context.Context, author string) ([]json.RawMessage, error) {
	local, err := s.LocalContactList(ctx, author)
	if err != nil || len(local) != 0 || s.contactListFallback == nil {
		return local, err
	}
	guard, ok := s.capabilities.replaceable.contact.(remoteContactCandidateGuard)
	if !ok {
		return nil, unsupportedCapabilityError("remote contact winner checks")
	}
	raw, fetchErr := s.contactListFallback(ctx, author)
	// Give an incoming local winner priority and respect a concurrent local
	// change that made the result ambiguous while the network was in flight.
	local, err = s.LocalContactList(ctx, author)
	if err != nil || len(local) != 0 {
		return local, err
	}
	if fetchErr != nil || len(raw) == 0 {
		return nil, fetchErr
	}
	validated := nostr.ValidateContactList(raw, nostr.Options{})
	if !validated.Valid() || validated.Event.Pubkey != author {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	event := validated.Event
	if nostr.ParseEventAttributes(event.ID, event.Tags).Expired(time.Now().Unix()) {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	allowed, err := guard.RemoteContactCandidateAllowed(ctx, author, event.ID, event.CreatedAt)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	return []json.RawMessage{validated.RawJSON}, nil
}
