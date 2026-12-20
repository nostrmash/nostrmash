package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// PersistFallbackEvent saves a relay-fetched raw event into the canonical
// events table after verifying the exact signed receipt and consulting the
// durable lifecycle authority.
func (s *PostgresStore) PersistFallbackEvent(ctx context.Context, eventID string, raw json.RawMessage) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("store is not initialized")
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" || len(raw) == 0 {
		return nil
	}

	signed := nostr.ParseAndValidate(raw, nostr.Options{})
	if !signed.Valid() || signed.Event.ID != eventID {
		return readmodel.ErrEventWithheld
	}
	event := signed.Event
	evt := model.Event{
		ID: event.ID, Pubkey: event.Pubkey, CreatedAt: event.CreatedAt, Kind: event.Kind,
		Content: event.Content, Sig: event.Sig, RawJSON: signed.RawJSON, FirstSeenAt: time.Now().UTC(),
	}
	if _, err := s.insertCanonicalEvent(ctx, evt, event.Tags, model.FallbackRelayURL, evt.FirstSeenAt, canonicalRelayLookup); err != nil {
		if isIdempotentConflict(err) {
			return nil
		}
		return fmt.Errorf("persist fallback event: %w", err)
	}
	return nil
}

func isIdempotentConflict(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "duplicate key") ||
		strings.Contains(err.Error(), "already exists") ||
		strings.Contains(err.Error(), "unique constraint")
}
