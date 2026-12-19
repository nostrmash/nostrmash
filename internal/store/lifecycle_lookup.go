package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func (s *PostgresStore) hydrateCanonicalWithPolicy(ctx context.Context, tx pgx.Tx, policy *lifecycle.Effective, closedBefore int64,
	path canonicalWritePath, event model.Event, tags [][]string, relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	closed := event.Kind == 1 && closedBefore > 0 && event.CreatedAt < closedBefore
	if path == canonicalGuardedNote || event.Kind == 1 && (policy != nil || closed) {
		visible, err := guardedNoteVisible(ctx, tx, event.ID, event.Pubkey, event.CreatedAt)
		if err != nil {
			return CanonicalInsertResult{}, err
		}
		if !visible {
			return CanonicalInsertResult{}, readmodel.ErrEventWithheld
		}
	}
	if policy == nil && !closed {
		return insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, s.jobPublisher)
	}
	return s.hydrateVerifiedLifecycleEvent(ctx, tx, policy, closed, event, tags, relayURL, seenAt)
}

func (s *PostgresStore) hydrateVerifiedLifecycleEvent(ctx context.Context, tx pgx.Tx, policy *lifecycle.Effective, closed bool,
	event model.Event, tags [][]string, relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	path := lifecycle.EventLookup
	if event.Kind == 0 {
		path = lifecycle.ProfileLookup
		var visible bool
		if err := tx.QueryRow(ctx, `SELECT NOT relay_intel_deleted($2,0,'',$1,$3)
			AND NOT EXISTS (SELECT FROM account_states WHERE pubkey=$2 AND state='blocked')`,
			event.ID, event.Pubkey, event.CreatedAt).Scan(&visible); err != nil {
			return CanonicalInsertResult{}, err
		}
		if !visible {
			return CanonicalInsertResult{}, readmodel.ErrEventWithheld
		}
	}
	intent := lifecycle.CanonicalCandidate
	if policy != nil {
		intent = policy.AcquisitionIntent(path, event.Kind)
	}
	if intent == lifecycle.OutsideScope || nostr.ParseEventAttributes(event.ID, tags).Expired(time.Now().Unix()) {
		return CanonicalInsertResult{}, readmodel.ErrEventWithheld
	}
	signed := &nostr.Event{ID: event.ID, Pubkey: event.Pubkey, Kind: event.Kind, CreatedAt: event.CreatedAt, Tags: tags}
	if closed || intent == lifecycle.LookupOnly {
		pending, complete, err := lifecycleDeletionEvidence(ctx, tx, signed)
		if err != nil {
			return CanonicalInsertResult{}, err
		}
		if pending || !complete {
			return CanonicalInsertResult{}, readmodel.ErrEventWithheld
		}
		return CanonicalInsertResult{}, readmodel.ErrLookupReadThrough
	}
	if intent == lifecycle.CurrentCandidate {
		current, retained, err := lifecycleCurrentCandidate(ctx, tx, signed)
		if err != nil {
			return CanonicalInsertResult{}, err
		}
		if !current {
			if retained {
				return CanonicalInsertResult{}, insertEventRelayProvenance(ctx, tx, event.ID, relayURL, seenAt, event.Pubkey)
			}
			return CanonicalInsertResult{}, readmodel.ErrEventWithheld
		}
	}
	return insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, s.jobPublisher)
}
