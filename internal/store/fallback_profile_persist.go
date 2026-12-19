package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

// PersistFallbackProfile stores an observed signed kind-0 event using the
// canonical writer. Normal derivation selects the winner and updates its
// profile and search projections.
func (s *PostgresStore) PersistFallbackProfile(ctx context.Context, pp readmodel.ObservedProfile) error {
	if s == nil || s.pool == nil {
		return errors.New("store is not initialized")
	}
	if len(pp.RelayObservations) == 0 {
		return errors.New("profile has no matching signed relay observation")
	}

	type validatedObservation struct {
		readmodel.RelayEventObservation
		event *nostr.Event
	}
	observations := make([]validatedObservation, 0, len(pp.RelayObservations))
	now := time.Now().UTC()
	for _, observation := range pp.RelayObservations {
		relay, err := relayurl.Normalize(observation.RelayURL, relayurl.NormalizeOptions{})
		if err != nil || observation.ObservedAt.IsZero() || observation.ObservedAt.After(now) {
			return errors.New("profile relay observation has invalid provenance")
		}
		signed := nostr.ParseAndValidate(observation.RawJSON, nostr.Options{})
		if !signed.Valid() || signed.Event.Kind != 0 || signed.Event.ID != pp.MetadataEventID ||
			signed.Event.Pubkey != pp.Pubkey || signed.Event.CreatedAt != pp.MetadataCreatedAt {
			return errors.New("signed profile observation does not match the selected event")
		}
		observation.RelayURL, observation.RawJSON = relay, signed.RawJSON
		observations = append(observations, validatedObservation{observation, signed.Event})
	}

	slices.SortStableFunc(observations, func(a, b validatedObservation) int {
		return a.ObservedAt.Compare(b.ObservedAt)
	})
	for _, observation := range observations {
		signed := observation.event
		event := model.Event{
			ID: signed.ID, Pubkey: signed.Pubkey, Sig: signed.Sig,
			CreatedAt: signed.CreatedAt, Kind: signed.Kind, Content: signed.Content,
			RawJSON: observation.RawJSON, FirstSeenAt: observation.ObservedAt,
		}
		if _, err := s.InsertGuardedProfile(ctx, event, signed.Tags, observation.RelayURL, observation.ObservedAt); err != nil {
			return fmt.Errorf("persist signed profile event: %w", err)
		}
	}
	return nil
}
