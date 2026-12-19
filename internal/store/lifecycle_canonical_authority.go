package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// claimCanonicalLifecycle locks deployment authority until the caller's write
// commits. A nil policy denotes a confirmed Legacy generation, never a missing
// row or an unreadable active manifest.
func claimCanonicalLifecycle(ctx context.Context, tx pgx.Tx) (*lifecycle.Effective, int64, error) {
	var generation uint64
	var digest *string
	var raw []byte
	var closedBefore int64
	if err := tx.QueryRow(ctx, `SELECT generation,digest,manifest,closed_before
		FROM lifecycle_claim_canonical_write()`).Scan(&generation, &digest, &raw, &closedBefore); err != nil {
		return nil, 0, fmt.Errorf("claim canonical lifecycle authority: %w", err)
	}
	if bound, ok := lifecycle.ServingFromContext(ctx); ok && (generation != bound.Generation ||
		generation != 0 && (digest == nil || *digest != bound.Digest)) {
		return nil, 0, ErrLifecycleGeneration
	}
	if generation == 0 {
		return nil, closedBefore, nil
	}
	var snapshot lifecycle.Effective
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return nil, 0, fmt.Errorf("decode active lifecycle manifest: %w", err)
	}
	if digest == nil || snapshot.Generation != generation || snapshot.Digest != *digest || snapshot.Application != "preview" {
		return nil, 0, errors.New("active lifecycle identity disagrees with the stored manifest")
	}
	policy, err := snapshot.VerifiedCopy()
	if err != nil {
		return nil, 0, err
	}
	return &policy, closedBefore, nil
}

func claimExpectedLifecycle(ctx context.Context, tx pgx.Tx, expected LifecycleProposalRef) (*lifecycle.Effective, int64, error) {
	policy, closed, err := claimCanonicalLifecycle(ctx, tx)
	if err != nil {
		return nil, 0, err
	}
	var observed LifecycleProposalRef
	if policy != nil {
		observed = LifecycleProposalRef{Generation: policy.Generation, Digest: policy.Digest}
	}
	if observed != expected {
		return nil, 0, ErrLifecycleGeneration
	}
	return policy, closed, nil
}

// requireLegacyBackfill reserves the original authority for historical writes.
// A return to Legacy cannot re-open a previously closed canonical interval.
func requireLegacyBackfill(ctx context.Context, tx pgx.Tx) error {
	policy, closedBefore, err := claimCanonicalLifecycle(ctx, tx)
	if err != nil {
		return err
	}
	if policy != nil || closedBefore != 0 {
		return errors.New("historical page ingestion requires separate recovery authority")
	}
	return nil
}

// WithLegacyReplayScope keeps the reviewed generation stable while replay
// uses the existing job handlers and their separate database transactions.
func (s *PostgresStore) WithLegacyReplayScope(ctx context.Context, run func(context.Context) error) error {
	if s.pool.Config().MaxConns < 2 {
		return errors.New("replay needs a separate connection for its lifecycle fence")
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := requireLegacyBackfill(ctx, tx); err != nil {
			return err
		}
		return run(ctx)
	})
}

// FenceOptionalSurface protects the projection commit from a concurrent
// policy change. Active lifecycle writers recheck source presence after the
// generation lock, since expiry could have run after the initial kind read.
func (s *PostgresStore) FenceOptionalSurface(ctx context.Context, tx pgx.Tx, id string, feature lifecycle.Feature) (bool, error) {
	policy, _, err := claimCanonicalLifecycle(ctx, tx)
	if err != nil || policy == nil {
		return err == nil, err
	}
	if !policy.Features[feature] {
		return false, nil
	}
	var present bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM events WHERE id=$1)`, id).Scan(&present)
	return present, err
}

// OwnsPool identifies the pool used by this authority's serving entry point.
func (s *PostgresStore) OwnsPool(pool *pgxpool.Pool) bool {
	return s != nil && s.pool != nil && s.pool == pool
}

// FenceCreatorEvidence protects the capture transaction between candidate
// selection and creation of its existing correction-window replay targets.
func (s *PostgresStore) FenceCreatorEvidence(ctx context.Context, tx pgx.Tx) error {
	policy, _, err := claimCanonicalLifecycle(ctx, tx)
	if err != nil {
		return err
	}
	if policy != nil && !policy.Features[lifecycle.Analytics] {
		return errors.New("creator capture is outside the active lifecycle policy")
	}
	return nil
}
