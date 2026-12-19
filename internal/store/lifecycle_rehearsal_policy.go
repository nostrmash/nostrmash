package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

const lifecycleRehearsalSchema = `CREATE TABLE IF NOT EXISTS lifecycle_rehearsal_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    generation bigint NOT NULL CHECK (generation>0),
    digest text NOT NULL CHECK (length(digest)=64),
    closed_before bigint NOT NULL DEFAULT 0,
    custody jsonb NOT NULL,
    proposal_bound boolean NOT NULL,
    scan_at timestamptz NOT NULL DEFAULT 'epoch',
    scan_seen_at timestamptz NOT NULL DEFAULT 'epoch',
    scan_id text NOT NULL DEFAULT '',
    scan_complete boolean NOT NULL DEFAULT false,
    scan_examined bigint NOT NULL DEFAULT 0,
    scan_expired bigint NOT NULL DEFAULT 0,
    search_trim_before timestamptz
)`

// LifecycleCustodyEvidence binds a bounded owner inventory to an exclusive
// cutoff and a validity window. The disposable operator supplies this data.
// A serving role cannot use it to attest to an external owner's production data.
type LifecycleCustodyEvidence struct {
	Owner      string    `json:"owner"`
	Before     time.Time `json:"before"`
	ValidUntil time.Time `json:"valid_until"`
	EventIDs   []string  `json:"event_ids"`
}

func lifecycleCustodyPins(evidence []LifecycleCustodyEvidence, now, cutoff time.Time) ([]string, error) {
	owners := map[string]bool{"creator": false, "enforcement": false, "financial": false, "user_references": false}
	pins := make([]string, 0)
	seen := make(map[string]bool)
	if len(evidence) > len(owners) {
		return nil, errors.New("lifecycle custody has too many owner inventories")
	}
	for _, receipt := range evidence {
		duplicate, known := owners[receipt.Owner]
		if !known || duplicate || receipt.Before.IsZero() || receipt.Before.After(now) ||
			!receipt.ValidUntil.After(now) || len(receipt.EventIDs) > 256 {
			return nil, errors.New("lifecycle custody has an invalid owner inventory")
		}
		if !cutoff.IsZero() && receipt.Before.Before(cutoff) {
			return nil, fmt.Errorf("lifecycle custody for %s does not cover the cutoff", receipt.Owner)
		}
		owners[receipt.Owner] = true
		for _, id := range receipt.EventIDs {
			if _, err := hex.DecodeString(id); err != nil || len(id) != 64 || strings.ToLower(id) != id {
				return nil, errors.New("lifecycle custody contains an invalid event ID")
			}
			if !seen[id] {
				pins = append(pins, id)
				seen[id] = true
			}
		}
	}
	if len(pins) > 256 {
		return nil, errors.New("lifecycle custody exceeds the bounded pin inventory")
	}
	if !cutoff.IsZero() && len(evidence) != len(owners) {
		return nil, errors.New("lifecycle expiry requires all owner inventories")
	}
	return pins, nil
}

func (s *PostgresStore) lifecycleRehearsal(policy lifecycle.Effective) (*LifecycleRehearsal, error) {
	if s == nil || s.pool == nil || policy.Application != "preview" ||
		policy.Generation == 0 || policy.Generation > math.MaxInt64 || len(policy.Digest) != 64 {
		return nil, errors.New("lifecycle rehearsal requires a resolved preview policy")
	}
	snapshot, err := policy.VerifiedCopy()
	if err != nil {
		return nil, err
	}
	primary, census, err := lifecycleLiveGroups(snapshot)
	if err != nil {
		return nil, err
	}
	return &LifecycleRehearsal{
		store: s, policy: snapshot,
		checkpointGroup:       primary,
		censusCheckpointGroup: census,
	}, nil
}

func lifecycleLiveGroups(snapshot lifecycle.Effective) (string, string, error) {
	primary := make(map[int]lifecycle.AcquisitionMode)
	for kind, mode := range snapshot.Acquisition {
		switch mode {
		case lifecycle.Full, lifecycle.CurrentState:
			primary[kind] = mode
		}
	}
	filters, err := json.Marshal(primary)
	if err != nil {
		return "", "", err
	}
	primaryHash := sha256.Sum256(filters)
	censusFilters, err := json.Marshal(snapshot.CensusKinds())
	if err != nil {
		return "", "", err
	}
	censusHash := sha256.Sum256(censusFilters)
	return "lifecycle-primary-v1-" + hex.EncodeToString(primaryHash[:]),
		"lifecycle-census-v1-" + hex.EncodeToString(censusHash[:]), nil
}

func (r *LifecycleRehearsal) bindSchema(ctx context.Context, tx pgx.Tx) error {
	if err := tx.QueryRow(ctx, "SELECT current_schema").Scan(&r.schema); err != nil {
		return err
	}
	if !strings.HasPrefix(r.schema, "test_lifecycle_trial_") {
		return errors.New("lifecycle rehearsal requires a disposable lifecycle test schema")
	}
	return nil
}

// OpenLifecycleRehearsal reconnects to an already installed generation.
func (s *PostgresStore) OpenLifecycleRehearsal(ctx context.Context, policy lifecycle.Effective) (*LifecycleRehearsal, error) {
	return s.openLifecycleRehearsal(ctx, policy, false)
}

// OpenProposedLifecycleRehearsal resumes a disposable rehearsal bound to the
// specified durable proposal. A newer proposal invalidates this generation.
func (s *PostgresStore) OpenProposedLifecycleRehearsal(ctx context.Context, ref LifecycleProposalRef) (*LifecycleRehearsal, error) {
	policy, err := s.rehearsalProposal(ctx, ref)
	if err != nil {
		return nil, err
	}
	return s.openLifecycleRehearsal(ctx, policy, true)
}

func (s *PostgresStore) openLifecycleRehearsal(ctx context.Context, policy lifecycle.Effective, proposalBound bool) (*LifecycleRehearsal, error) {
	r, err := s.lifecycleRehearsal(policy)
	if err != nil {
		return nil, err
	}
	r.proposalBound = proposalBound
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := r.bindSchema(ctx, tx); err != nil {
			return err
		}
		_, err := r.readGeneration(ctx, tx, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}

// InstallLifecycleRehearsal initializes or replaces a disposable policy.
// Advancing takes the same row lock as expiry and leaves the replay frontier
// intact. Any incomplete scan is re-evaluated in the new generation.
func (s *PostgresStore) InstallLifecycleRehearsal(ctx context.Context, prior *LifecycleRehearsal, policy lifecycle.Effective, evidence []LifecycleCustodyEvidence) (*LifecycleRehearsal, error) {
	return s.installLifecycleRehearsal(ctx, prior, policy, evidence, false)
}

// InstallProposedLifecycleRehearsal exercises the exact reviewed policy from
// the durable authority in a disposable schema. It leaves service policy legacy.
func (s *PostgresStore) InstallProposedLifecycleRehearsal(ctx context.Context, prior *LifecycleRehearsal, ref LifecycleProposalRef) (*LifecycleRehearsal, error) {
	policy, err := s.rehearsalProposal(ctx, ref)
	if err != nil {
		return nil, err
	}
	return s.installLifecycleRehearsal(ctx, prior, policy, nil, true)
}

func (s *PostgresStore) rehearsalProposal(ctx context.Context, ref LifecycleProposalRef) (lifecycle.Effective, error) {
	if s == nil || s.pool == nil {
		return lifecycle.Effective{}, errors.New("lifecycle rehearsal requires a database")
	}
	state, err := ReadLifecycleAuthority(ctx, s.pool)
	if err != nil {
		return lifecycle.Effective{}, err
	}
	if state.ActiveGeneration != 0 || state.Proposed == nil || state.Proposed.LifecycleProposalRef != ref {
		return lifecycle.Effective{}, ErrLifecycleGeneration
	}
	return state.Proposed.Policy, nil
}

func (s *PostgresStore) installLifecycleRehearsal(ctx context.Context, prior *LifecycleRehearsal, policy lifecycle.Effective, evidence []LifecycleCustodyEvidence, proposalBound bool) (*LifecycleRehearsal, error) {
	r, err := s.lifecycleRehearsal(policy)
	if err != nil {
		return nil, err
	}
	r.proposalBound = proposalBound
	if prior != nil {
		if !prior.OwnsPool(s.pool) || r.policy.Generation <= prior.policy.Generation || prior.proposalBound != proposalBound {
			return nil, ErrLifecycleGeneration
		}
		if _, err := lifecycle.Compare(prior.policy, r.policy); err != nil {
			return nil, err
		}
	}
	if _, err := lifecycleCustodyPins(evidence, time.Now(), time.Time{}); err != nil {
		return nil, err
	}
	custody, err := json.Marshal(evidence)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := r.bindSchema(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout='1500ms'; SET LOCAL lock_timeout='150ms'"); err != nil {
			return err
		}
		if err := r.fenceProposal(ctx, tx); err != nil {
			return err
		}
		if prior == nil {
			if _, err := tx.Exec(ctx, lifecycleRehearsalSchema); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `INSERT INTO lifecycle_rehearsal_policy (generation,digest,custody,proposal_bound)
				VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, r.policy.Generation, r.policy.Digest, custody, r.proposalBound)
			if err == nil && tag.RowsAffected() == 0 {
				return ErrLifecycleGeneration
			}
			return err
		}
		if _, err := prior.readInstalledGeneration(ctx, tx, true); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE lifecycle_rehearsal_policy
			SET generation=$1, digest=$2, custody=$3, scan_at='epoch', scan_seen_at='epoch', scan_id='',
			    scan_complete=false, scan_examined=0, scan_expired=0, search_trim_before=NULL WHERE singleton`, r.policy.Generation, r.policy.Digest, custody)
		if err != nil {
			return err
		}
		return retention.ResetRehearsalSearchTrim(ctx, tx)
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}
