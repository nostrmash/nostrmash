package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

var ErrLifecycleProposalChanged = errors.New("lifecycle proposal changed since review")

// LifecycleProposalRef identifies the exact previous proposal for compare-and-swap.
// A zero value means the authority has no previous proposal.
type LifecycleProposalRef struct {
	Generation uint64 `json:"generation"`
	Digest     string `json:"digest"`
}

type LifecycleProposal struct {
	LifecycleProposalRef
	Policy     lifecycle.Effective `json:"policy"`
	PreparedAt time.Time           `json:"prepared_at"`
	PreparedBy string              `json:"prepared_by"`
}

type LifecycleAuthority struct {
	ActiveGeneration uint64             `json:"active_generation"`
	ActiveDigest     string             `json:"active_digest,omitempty"`
	AppliedPolicy    string             `json:"applied_policy"`
	Proposed         *LifecycleProposal `json:"proposed,omitempty"`
}

type lifecycleAuthorityReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func readLifecycleAuthority(ctx context.Context, db lifecycleAuthorityReader, lock bool) (LifecycleAuthority, error) {
	// The inactive foundation has no active_digest column. A legacy read
	// must keep working on that additive schema as well as on staged heads.
	statement := `SELECT s.active_generation, a.digest, a.effective_policy,
	                  g.generation, g.digest, g.effective_policy, g.prepared_at, g.prepared_by::text
	              FROM lifecycle_policy_state s
	              LEFT JOIN lifecycle_policy_generations a
	                ON a.generation=s.active_generation AND a.digest=to_jsonb(s)->>'active_digest'
	              LEFT JOIN lifecycle_policy_generations g ON g.generation = s.proposed_generation
	              WHERE s.singleton`
	if lock {
		statement += " FOR UPDATE OF s"
	}
	var state LifecycleAuthority
	var generation *uint64
	var digest, actor, activeDigest *string
	var prepared *time.Time
	var raw, activeRaw []byte
	if err := db.QueryRow(ctx, statement).Scan(&state.ActiveGeneration, &activeDigest, &activeRaw,
		&generation, &digest, &raw, &prepared, &actor); err != nil {
		return state, fmt.Errorf("read lifecycle authority: %w", err)
	}
	state.AppliedPolicy = string(lifecycle.Legacy)
	if state.ActiveGeneration != 0 {
		policy, err := verifyStoredLifecycleManifest(state.ActiveGeneration, activeDigest, activeRaw)
		if err != nil {
			return state, fmt.Errorf("read active lifecycle manifest: %w", err)
		}
		state.ActiveDigest, state.AppliedPolicy = policy.Digest, string(policy.Preset)
	}
	if generation == nil {
		return state, nil
	}
	snapshot, err := verifyStoredLifecycleManifest(*generation, digest, raw)
	if err != nil {
		return state, fmt.Errorf("read proposed lifecycle manifest: %w", err)
	}
	state.Proposed = &LifecycleProposal{LifecycleProposalRef{*generation, *digest}, snapshot, *prepared, *actor}
	return state, nil
}

func verifyStoredLifecycleManifest(generation uint64, digest *string, raw []byte) (lifecycle.Effective, error) {
	var manifest lifecycle.Effective
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return manifest, err
	}
	if digest == nil || manifest.Generation != generation || manifest.Digest != *digest || manifest.Application != "preview" {
		return manifest, errors.New("stored lifecycle identity disagrees with its manifest")
	}
	return manifest.VerifiedCopy()
}

func checkActiveLifecycleGeneration(generation uint64) error {
	if generation != 0 {
		return errors.New("binary does not support the active lifecycle generation")
	}
	return nil
}

// ReadLifecycleAuthority reports the policy the application actually applies
// and the latest proposal. A locally resolved preview never changes this state.
func ReadLifecycleAuthority(ctx context.Context, pool *pgxpool.Pool) (LifecycleAuthority, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return readLifecycleAuthority(ctx, pool, false)
}

// ProposeLifecyclePolicy records a normalized proposal without modifying the
// active policy. An interrupted or competing review cannot replace its parent.
func ProposeLifecyclePolicy(ctx context.Context, pool *pgxpool.Pool, policy lifecycle.Effective, previous LifecycleProposalRef) (LifecycleAuthority, error) {
	snapshot, err := policy.VerifiedCopy()
	if err != nil {
		return LifecycleAuthority{}, err
	}
	if snapshot.Application != "preview" || snapshot.Generation == 0 || snapshot.Generation > math.MaxInt64 {
		return LifecycleAuthority{}, errors.New("lifecycle proposal requires a supported explicit generation")
	}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return LifecycleAuthority{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var result LifecycleAuthority
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='500ms'; SET LOCAL statement_timeout='2s'"); err != nil {
			return err
		}
		state, err := readLifecycleAuthority(ctx, tx, true)
		if err != nil {
			return err
		}
		if state.ActiveGeneration != 0 {
			return errors.New("replacing the lifecycle proposal requires Legacy authority")
		}
		var existing LifecycleProposalRef
		if state.Proposed != nil {
			existing = state.Proposed.LifecycleProposalRef
			if existing.Generation == snapshot.Generation && existing.Digest == snapshot.Digest {
				// Idempotent after uncertainty about the original commit.
				result = state
				return nil
			}
		}
		if existing != previous || snapshot.Generation <= existing.Generation {
			return ErrLifecycleProposalChanged
		}
		// The operator owns this bounded audit trail. It is independent of
		// ingestion volume, and exhausting it requires explicit review.
		var count int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM lifecycle_policy_generations LIMIT 128) g`).Scan(&count); err != nil {
			return err
		}
		if count >= 128 {
			return errors.New("lifecycle proposal audit requires reconciliation")
		}
		var prepared time.Time
		var actor string
		if err := tx.QueryRow(ctx, `INSERT INTO lifecycle_policy_generations (generation, digest, effective_policy, previous_generation)
		                            VALUES ($1, $2, $3, NULLIF($4::bigint,0)) RETURNING prepared_at, prepared_by::text`,
			snapshot.Generation, snapshot.Digest, payload, existing.Generation).Scan(&prepared, &actor); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE lifecycle_policy_state SET proposed_generation=$1 WHERE singleton`, snapshot.Generation); err != nil {
			return err
		}
		state.Proposed = &LifecycleProposal{LifecycleProposalRef{snapshot.Generation, snapshot.Digest}, snapshot, prepared, actor}
		result = state
		return nil
	})
	if err != nil {
		return LifecycleAuthority{}, err
	}
	return result, nil
}

// BindActiveLifecycleWriter ties a storage transaction to a reviewed active
// policy. Its row lock serializes the transaction against a policy cutover.
// The production release still allows only legacy authority; activation needs
// independently qualified entry points and explicitly enabled SQL barriers.
func BindActiveLifecycleWriter(ctx context.Context, tx pgx.Tx, expected LifecycleProposalRef) error {
	if expected.Generation == 0 || expected.Generation > math.MaxInt64 || len(expected.Digest) != 64 {
		return errors.New("lifecycle writer needs an exact nonlegacy generation")
	}
	if _, err := tx.Exec(ctx, "SELECT lifecycle_bind_active_writer($1,$2)", expected.Generation, expected.Digest); err != nil {
		return fmt.Errorf("bind lifecycle writer: %w", err)
	}
	return nil
}
