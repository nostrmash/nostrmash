package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

var ErrLifecycleGeneration = errors.New("lifecycle rehearsal generation changed")

// LifecycleRehearsal exercises real store paths in a disposable schema.
// No serving role constructs it or creates its ownership table.
type LifecycleRehearsal struct {
	store                 *PostgresStore
	policy                lifecycle.Effective
	schema                string
	proposalBound         bool
	checkpointGroup       string
	censusCheckpointGroup string
}

func (r *LifecycleRehearsal) OwnsPool(pool *pgxpool.Pool) bool {
	return r != nil && r.store.pool == pool
}

func (r *LifecycleRehearsal) readGeneration(ctx context.Context, tx pgx.Tx, exclusive bool) (int64, error) {
	if err := r.fenceProposal(ctx, tx); err != nil {
		return 0, err
	}
	return r.readInstalledGeneration(ctx, tx, exclusive)
}

func (r *LifecycleRehearsal) fenceProposal(ctx context.Context, tx pgx.Tx) error {
	if !r.proposalBound {
		return nil
	}
	// Always lock the authority row before the rehearsal row. A proposal
	// change waits for previous policy decisions to commit or roll back.
	var eligible bool
	if err := tx.QueryRow(ctx, `SELECT coalesce(g.generation=$1 AND g.digest=$2,false)
		FROM lifecycle_policy_state s
		LEFT JOIN lifecycle_policy_generations g ON g.generation=s.proposed_generation
		WHERE s.singleton AND s.active_generation=0 FOR SHARE OF s`,
		r.policy.Generation, r.policy.Digest).Scan(&eligible); err != nil {
		return fmt.Errorf("read proposed lifecycle generation: %w", err)
	}
	if !eligible {
		return ErrLifecycleGeneration
	}
	return nil
}

func (r *LifecycleRehearsal) readInstalledGeneration(ctx context.Context, tx pgx.Tx, exclusive bool) (int64, error) {
	query := `SELECT generation, digest, closed_before FROM lifecycle_rehearsal_policy
	           WHERE singleton AND current_schema()=$1 AND proposal_bound=$2 FOR SHARE`
	if exclusive {
		query = `SELECT generation, digest, closed_before FROM lifecycle_rehearsal_policy
		          WHERE singleton AND current_schema()=$1 AND proposal_bound=$2 FOR UPDATE`
	}
	var generation, closedBefore int64
	var digest string
	if err := tx.QueryRow(ctx, query, r.schema, r.proposalBound).Scan(&generation, &digest, &closedBefore); err != nil {
		return 0, fmt.Errorf("read lifecycle authority: %w", err)
	}
	if uint64(generation) != r.policy.Generation || digest != r.policy.Digest {
		return 0, ErrLifecycleGeneration
	}
	return closedBefore, nil
}

// AcquisitionIntent reports the installed rehearsal's resolved intake scope.
func (r *LifecycleRehearsal) AcquisitionIntent(path lifecycle.AcquisitionPath, kind int) lifecycle.Intent {
	return r.policy.AcquisitionIntent(path, kind)
}

type LifecycleIntake struct {
	Path               lifecycle.AcquisitionPath
	RelayURL           string
	Payload            []byte
	RequestedID        string
	RequestedPubkey    string
	RequestedCreatedAt int64
	SeenAt             time.Time
	LiveObservation    bool
}

type LifecycleIntakeResult struct {
	Disposition       string
	Inserted          bool
	Signed            []byte
	MissingAncestors  bool
	VerifiedID        string
	VerifiedCreatedAt int64
	Activity          *lifecycle.StateActivity
}

// Ingest handles bounded signed background, exact note, and profile receipts.
// Publication and backfill keep their distinct owners.
func (r *LifecycleRehearsal) Ingest(ctx context.Context, req LifecycleIntake) (LifecycleIntakeResult, error) {
	return r.IngestValidated(ctx, req, nostr.ParseAndValidate(req.Payload, nostr.Options{}))
}

// IngestValidated accepts the normal processor's verified result under the
// rehearsal generation. The original signed JSON comes from that result.
func (r *LifecycleRehearsal) IngestValidated(ctx context.Context, req LifecycleIntake, signed nostr.ValidationResult) (result LifecycleIntakeResult, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if req.Path != lifecycle.Background && req.Path != lifecycle.EventLookup && req.Path != lifecycle.ProfileLookup {
		return result, errors.New("lifecycle path has a separate authority")
	}
	now := time.Now().UTC()
	if req.SeenAt.IsZero() || req.SeenAt.After(now) ||
		(req.Path == lifecycle.EventLookup && (req.RequestedID == "" || now.Sub(req.SeenAt) > 10*time.Second)) {
		return result, errors.New("lifecycle receipt is outside its observation window")
	}
	relay, err := relayurl.NormalizePublic(req.RelayURL)
	if err != nil {
		return result, err
	}
	if !signed.Valid() {
		return result, errors.New("invalid signed lifecycle event")
	}
	e := signed.Event
	attrs := nostr.ParseEventAttributes(e.ID, e.Tags)
	if attrs.Expired(req.SeenAt.Unix()) || req.Path == lifecycle.EventLookup && attrs.Expired(now.Unix()) {
		return result, readmodel.ErrEventWithheld
	}
	switch req.Path {
	case lifecycle.EventLookup:
		if e.ID != req.RequestedID || e.Kind != 1 {
			return result, readmodel.ErrEventWithheld
		}
	case lifecycle.ProfileLookup:
		if e.Kind != 0 || e.ID != req.RequestedID || e.Pubkey != req.RequestedPubkey || e.CreatedAt != req.RequestedCreatedAt {
			return result, readmodel.ErrEventWithheld
		}
	}
	intent := r.policy.AcquisitionIntent(req.Path, e.Kind)
	err = pgx.BeginTxFunc(ctx, r.store.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		closedBefore, err := r.readGeneration(ctx, tx, false)
		if err != nil {
			return err
		}
		if intent == lifecycle.OutsideScope {
			result.Disposition = "outside_scope"
			return nil
		}
		if req.Path == lifecycle.EventLookup {
			for _, tag := range e.Tags {
				if len(tag) != 0 && tag[0] == "-" {
					return readmodel.ErrEventWithheld
				}
			}
		}
		if req.Path == lifecycle.ProfileLookup {
			var visible bool
			if err := tx.QueryRow(ctx, `SELECT NOT relay_intel_deleted($2,0,'',$1,$3)
			    AND NOT EXISTS (SELECT FROM account_states WHERE pubkey=$2 AND state='blocked')`,
				e.ID, e.Pubkey, e.CreatedAt).Scan(&visible); err != nil {
				return err
			}
			if !visible {
				return readmodel.ErrEventWithheld
			}
		}
		if e.Kind == 1 {
			visible, err := guardedNoteVisible(ctx, tx, e.ID, e.Pubkey, e.CreatedAt)
			if err != nil {
				return err
			}
			if !visible {
				return readmodel.ErrEventWithheld
			}
		}
		if intent == lifecycle.LookupOnly || req.Path == lifecycle.EventLookup && e.CreatedAt < closedBefore {
			pending, complete, err := lifecycleDeletionEvidence(ctx, tx, e)
			if err != nil {
				return err
			}
			if pending {
				return readmodel.ErrEventWithheld
			}
			if !complete {
				result.Disposition = "lookup_unresolved"
				return nil
			}
			result = LifecycleIntakeResult{Disposition: "lookup_only", Signed: signed.RawJSON}
			return markMissingLifecycleLookupAncestors(ctx, tx, e, now, &result)
		}
		if e.Kind == 1 && e.CreatedAt < closedBefore {
			// A covered old receipt may be observed again while its exact
			// source is still retained. A missing row cannot reenter history.
			var exists bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM events WHERE id=$1)", e.ID).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				result.Disposition = "closed_history"
				return nil
			}
		}
		if intent == lifecycle.CensusOnly {
			result.Disposition = "census"
			result.Inserted, err = recordKindCensusTx(ctx, tx, e.ID, e.Pubkey, e.Kind, e.CreatedAt)
			return err
		}
		if intent == lifecycle.CurrentCandidate {
			current, retained, err := lifecycleCurrentCandidate(ctx, tx, e)
			if err != nil {
				return err
			}
			if !current {
				if retained {
					if err := insertEventRelayProvenance(ctx, tx, e.ID, relay, req.SeenAt, e.Pubkey); err != nil {
						return err
					}
					result.Disposition = "canonical_duplicate"
					return nil
				}
				result.Disposition = "superseded"
				return nil
			}
		}
		event := model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind, CreatedAt: e.CreatedAt,
			Sig: e.Sig, Content: e.Content, FirstSeenAt: req.SeenAt, RawJSON: signed.RawJSON}
		saved, err := insertCanonicalEventTx(ctx, tx, event, e.Tags, relay, req.SeenAt, r.store.jobPublisher)
		if err != nil {
			return err
		}
		if saved.ReplyBlocked || req.Path != lifecycle.Background && saved.SkipRelaySightings {
			result.Disposition = "withheld"
			return nil
		}
		result.Disposition, result.Inserted = "canonical", saved.EventInserted
		if e.Kind == 1 {
			if req.Path == lifecycle.EventLookup {
				return markMissingLifecycleLookupAncestors(ctx, tx, e, now, &result)
			}
			if r.policy.State != nil && req.LiveObservation && saved.EventInserted && !saved.SkipRelaySightings {
				if err := r.previewNoteActivity(ctx, tx, req, e, &result); err != nil {
					return err
				}
			}
			return markMissingLifecycleAncestors(ctx, tx, e.Tags, &result)
		}
		return nil
	})
	if err != nil {
		return LifecycleIntakeResult{}, err
	}
	if result.Disposition == "withheld" {
		return LifecycleIntakeResult{}, readmodel.ErrEventWithheld
	}
	if req.Path == lifecycle.Background && (result.Disposition == "canonical" || result.Disposition == "canonical_duplicate" || result.Disposition == "census") {
		result.VerifiedID, result.VerifiedCreatedAt = e.ID, e.CreatedAt
	}
	return result, nil
}

func (r *LifecycleRehearsal) previewNoteActivity(ctx context.Context, tx pgx.Tx, req LifecycleIntake, event *nostr.Event, result *LifecycleIntakeResult) error {
	for _, tag := range event.Tags {
		if len(tag) != 0 && tag[0] == "-" {
			return nil
		}
	}
	activity, qualifies := r.policy.State.ClassifyActivity(lifecycle.StateReceipt{Kind: event.Kind, Path: req.Path,
		FirstCommit: true, Public: true, LiveObservation: true,
		AuthoredAt: time.Unix(event.CreatedAt, 0), AcceptedAt: req.SeenAt})
	if !qualifies {
		return nil
	}
	pending, complete, err := lifecycleDeletionEvidence(ctx, tx, event)
	if err == nil && complete && !pending {
		result.Activity = &activity
	}
	return err
}

func lifecycleDeletionEvidence(ctx context.Context, tx pgx.Tx, e *nostr.Event) (pending, complete bool, err error) {
	// An accepted signed deletion can precede its materialised ledger row.
	// The indexed exact-tag bound keeps relay-backed lookup work predictable.
	// Saturation leaves a coverage gap instead of returning a signed payload.
	err = tx.QueryRow(ctx, `WITH refs AS MATERIALIZED (
		SELECT event_id,value_index FROM event_tags WHERE tag_name='e' AND value=$1 LIMIT 33
	)
	SELECT EXISTS(SELECT FROM refs JOIN events d ON d.id=refs.event_id
	              WHERE refs.value_index=0 AND d.kind=5 AND d.pubkey=$2),
	       (SELECT count(*)<33 FROM refs)
	`, e.ID, e.Pubkey).Scan(&pending, &complete)
	return pending, complete, err
}

func markMissingLifecycleAncestors(ctx context.Context, tx pgx.Tx, tags [][]string, result *LifecycleIntakeResult) error {
	refs := nostr.DeriveETagReferences(tags)
	parent := nostr.FirstETagByRelation(refs, "reply")
	root := nostr.FirstETagByRelation(refs, "root")
	if parent == "" && root == "" {
		return nil
	}
	return tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM unnest(ARRAY[$1::text,$2::text]) a(id)
		WHERE a.id<>'' AND NOT EXISTS (SELECT FROM events WHERE id=a.id AND kind=1)
	)`, parent, root).Scan(&result.MissingAncestors)
}

func lifecycleCurrentCandidate(ctx context.Context, tx pgx.Tx, event *nostr.Event) (current, retained bool, err error) {
	if _, err := tx.Exec(ctx, "SELECT relay_intel_lock_coordinate($1,$2,'')", event.Pubkey, event.Kind); err != nil {
		return false, false, err
	}
	var visible, newer, stored bool
	err = tx.QueryRow(ctx, `
		SELECT NOT relay_intel_deleted($1,$2,'',$3,$4),
		       EXISTS (
		           SELECT FROM events other WHERE other.pubkey=$1 AND other.kind=$2
		             AND (other.created_at>$4 OR (other.created_at=$4 AND other.id<$3))
		             AND NOT relay_intel_deleted($1,$2,'',other.id,other.created_at)
		       ),
		       EXISTS (SELECT FROM events WHERE id=$3 AND NOT compact_reply)
		`, event.Pubkey, event.Kind, event.ID, event.CreatedAt).Scan(&visible, &newer, &stored)
	return visible && !newer, visible && stored, err
}

// ProjectSurface gates the existing optional projector for live jobs, replay
// and repair. Mandatory or independently-owned projections travel separately.
func (r *LifecycleRehearsal) ProjectSurface(ctx context.Context, id string, project func(context.Context, pgx.Tx, string) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return pgx.BeginFunc(ctx, r.store.pool, func(tx pgx.Tx) error {
		if _, err := r.readGeneration(ctx, tx, false); err != nil {
			return err
		}
		var kind int
		if err := tx.QueryRow(ctx, "SELECT kind FROM events WHERE id=$1", id).Scan(&kind); err != nil {
			return err
		}
		feature, optional := lifecycle.OptionalSurface(kind)
		if optional && !r.policy.Features[feature] {
			return nil
		}
		return project(ctx, tx, id)
	})
}
