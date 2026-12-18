package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

var ErrLifecyclePublicationOutOfScope = errors.New("local publication is outside the deployment policy")

// StorePublishedEvent is the legacy implementation of the explicit local
// publication path. Relay delivery is owned by the caller.
func (s *PostgresStore) StorePublishedEvent(ctx context.Context, event model.Event, tags [][]string, relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	return s.InsertCanonicalEventWithResult(ctx, event, tags, relayURL, seenAt)
}

// StorePublishedEvent on a fenced policy qualifies the local write separately
// from a relay request. The transport has already verified the signed event.
func (r *LifecycleRehearsal) StorePublishedEvent(ctx context.Context, event model.Event, tags [][]string, relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result CanonicalInsertResult
	err := pgx.BeginFunc(ctx, r.store.pool, func(tx pgx.Tx) error {
		closedBefore, err := r.readGeneration(ctx, tx, false)
		if err != nil {
			return err
		}
		signed := &nostr.Event{ID: event.ID, Pubkey: event.Pubkey, Kind: event.Kind, CreatedAt: event.CreatedAt, Tags: tags}
		if nostr.ParseEventAttributes(signed.ID, signed.Tags).Expired(seenAt.Unix()) {
			return readmodel.ErrEventWithheld
		}
		if !r.policy.Features[lifecycle.Primal] {
			return ErrLifecyclePublicationOutOfScope
		}
		mode := r.policy.Acquisition[event.Kind]
		if mode != lifecycle.Full && mode != lifecycle.CurrentState {
			return ErrLifecyclePublicationOutOfScope
		}
		if event.Kind == 1 && event.CreatedAt < closedBefore {
			var committed bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM events WHERE id=$1)`, event.ID).Scan(&committed); err != nil {
				return err
			}
			if !committed {
				return ErrLifecyclePublicationOutOfScope
			}
		}
		// Only already accepted revisions may count as duplicates. Current
		// ordering shares the canonical coordinate lock with relay ingestion.
		if mode == lifecycle.CurrentState {
			current, retained, err := lifecycleCurrentCandidate(ctx, tx, signed)
			if err != nil {
				return err
			}
			if !current {
				if retained {
					return insertEventRelayProvenance(ctx, tx, event.ID, relayURL, seenAt, event.Pubkey)
				}
				return ErrLifecyclePublicationOutOfScope
			}
		}
		result, err = insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, r.store.jobPublisher)
		return err
	})
	if err != nil {
		return CanonicalInsertResult{}, err
	}
	return result, nil
}
