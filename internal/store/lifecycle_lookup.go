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
		if closed {
			return CanonicalInsertResult{}, readmodel.ErrLookupOutsideRetention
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
				err := insertEventRelayProvenance(ctx, tx, event.ID, relayURL, seenAt, event.Pubkey)
				return CanonicalInsertResult{RelayRecorded: err == nil}, err
			}
			return CanonicalInsertResult{}, readmodel.ErrEventWithheld
		}
	}
	return insertCanonicalEventTx(ctx, tx, event, tags, relayURL, seenAt, s.jobPublisher)
}

// GuardedNoteSource is the identity of a note already verified by the relay
// reader. Visibility and signed deletion evidence are checked against local data.
type GuardedNoteSource struct {
	ID        string `json:"id"`
	Pubkey    string `json:"pubkey"`
	CreatedAt int64  `json:"created_at"`
}

func (s *PostgresStore) GuardedNoteReadThrough(ctx context.Context, notes []GuardedNoteSource) (map[string]bool, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT n.id
		FROM jsonb_to_recordset($1::jsonb) AS n(id text,pubkey text,created_at bigint)
		CROSS JOIN LATERAL (
		    SELECT count(*) < 33 AS complete,
		           coalesce(bool_or(r.value_index=0 AND d.kind=5 AND d.pubkey=n.pubkey),false) AS pending
		    FROM (SELECT event_id,value_index FROM event_tags
		          WHERE tag_name='e' AND value=n.id LIMIT 33) r
		    LEFT JOIN events d ON d.id=r.event_id
		) AS evidence
		WHERE evidence.complete AND NOT evidence.pending
		  AND NOT relay_intel_deleted(n.pubkey,1,'',n.id,n.created_at)
		  AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=n.pubkey AND a.state='blocked')
		  AND NOT EXISTS (SELECT FROM spam_accounts a WHERE a.pubkey=n.pubkey)
	`, notes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	visible := make(map[string]bool, len(notes))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		visible[id] = true
	}
	return visible, rows.Err()
}

// NoteCohortFrontier is a read-only observation, never admission authority.
// A missing, transitioning or unreadable policy cannot prove eligibility.
func (s *PostgresStore) NoteCohortFrontier(ctx context.Context) (int64, error) {
	bound, ok := lifecycle.ServingFromContext(ctx)
	if !ok || bound.Generation == 0 {
		return 0, ErrLifecycleGeneration
	}
	var closed int64
	err := s.pool.QueryRow(ctx, "SELECT canonical_closed_before FROM lifecycle_policy_state WHERE singleton AND active_generation=$1 AND active_digest=$2", bound.Generation, bound.Digest).Scan(&closed)
	return closed, err
}

// ProfileCohortVisible checks the enrolled version against the bound generation
// and the profile admission exclusions. It grants no serving or writing rights.
func (s *PostgresStore) ProfileCohortVisible(ctx context.Context, key, id string, created int64) (bool, error) {
	bound, ok := lifecycle.ServingFromContext(ctx)
	if !ok || bound.Generation == 0 {
		return false, ErrLifecycleGeneration
	}
	var visible bool
	err := s.pool.QueryRow(ctx, `SELECT NOT relay_intel_deleted($1,0,'',$2,$3)
 AND NOT EXISTS(SELECT FROM account_states WHERE pubkey=$1 AND state='blocked')
 FROM lifecycle_policy_state WHERE singleton AND active_generation=$4 AND active_digest=$5`,
		key, id, created, bound.Generation, bound.Digest).Scan(&visible)
	return visible, err
}
