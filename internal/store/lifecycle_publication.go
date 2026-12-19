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

// StorePublishedEvent binds local publication to the active durable authority.
// Remote relay delivery remains owned by the transport.
func (s *PostgresStore) StorePublishedEvent(ctx context.Context, event model.Event, tags [][]string, relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	return s.insertCanonicalEvent(ctx, event, tags, relayURL, seenAt, canonicalPublication)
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
		result, err = r.store.publishCanonicalWithPolicy(ctx, tx, &r.policy, closedBefore, event, tags, relayURL, seenAt)
		return err
	})
	if err != nil {
		return CanonicalInsertResult{}, err
	}
	return result, nil
}

// publishCanonicalWithPolicy is shared by the serving writer and the retention
// rehearsal. Both authorize the exact policy inside the same transaction.
func (s *PostgresStore) publishCanonicalWithPolicy(ctx context.Context, tx pgx.Tx, policy *lifecycle.Effective, closedBefore int64,
	event model.Event, tags [][]string, relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	if closedBefore > 0 && event.Kind == 1 && event.CreatedAt < closedBefore {
		var committed bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM events WHERE id=$1)`, event.ID).Scan(&committed); err != nil {
			return CanonicalInsertResult{}, err
		}
		if !committed {
			return CanonicalInsertResult{}, ErrLifecyclePublicationOutOfScope
		}
	}
	if policy == nil {
		return insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, s.jobPublisher)
	}
	if nostr.ParseEventAttributes(event.ID, tags).Expired(seenAt.Unix()) {
		return CanonicalInsertResult{}, readmodel.ErrEventWithheld
	}
	// Signed deletions remain an enforcement input even when the optional
	// publication feature is disabled. Normal canonical checks still apply.
	if event.Kind == 5 {
		return insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, s.jobPublisher)
	}
	mode := policy.Acquisition[event.Kind]
	if !policy.Features[lifecycle.Primal] || mode != lifecycle.Full && mode != lifecycle.CurrentState {
		return CanonicalInsertResult{}, ErrLifecyclePublicationOutOfScope
	}
	if mode == lifecycle.CurrentState {
		signed := &nostr.Event{ID: event.ID, Pubkey: event.Pubkey, Kind: event.Kind, CreatedAt: event.CreatedAt, Tags: tags}
		current, retained, err := lifecycleCurrentCandidate(ctx, tx, signed)
		if err != nil {
			return CanonicalInsertResult{}, err
		}
		if !current {
			if retained {
				return CanonicalInsertResult{}, insertEventRelayProvenance(ctx, tx, event.ID, relayURL, seenAt, event.Pubkey)
			}
			return CanonicalInsertResult{}, ErrLifecyclePublicationOutOfScope
		}
	}
	return insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, s.jobPublisher)
}
