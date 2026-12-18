package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/model"
)

// LiveSubscription gives the ordinary relay connector both filter lanes and
// the primary resume key. A retention-only change can keep the live checkpoints.
// A changed live acquisition mode will start from the bounded bootstrap horizon.
func (r *LifecycleRehearsal) LiveSubscription() (primary, census []int, checkpointGroup string) {
	return r.policy.PrimaryKinds(), r.policy.CensusKinds(), r.checkpointGroup
}

// CensusCheckpointGroup keeps counts from advancing the canonical resume cursor.
func (r *LifecycleRehearsal) CensusCheckpointGroup() string {
	return r.censusCheckpointGroup
}

func (r *LifecycleRehearsal) liveCheckpointScope(mode, group string) bool {
	return mode == model.ModeLive && (group == r.checkpointGroup || group == r.censusCheckpointGroup)
}

// GetIngestCheckpoint is scoped to the disposable policy's exact live filters
// and uses the ordinary checkpoint store and resume resolver contract.
func (r *LifecycleRehearsal) GetIngestCheckpoint(ctx context.Context, relayURL, mode, group string) (*model.IngestCheckpoint, error) {
	if !r.liveCheckpointScope(mode, group) {
		return nil, errors.New("checkpoint is outside the rehearsal live subscription")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var checkpoint *model.IngestCheckpoint
	err := pgx.BeginFunc(ctx, r.store.pool, func(tx pgx.Tx) error {
		if _, err := r.readGeneration(ctx, tx, false); err != nil {
			return err
		}
		var err error
		checkpoint, err = getIngestCheckpoint(ctx, tx, relayURL, mode, group)
		return err
	})
	if err != nil {
		return nil, err
	}
	return checkpoint, nil
}

// UpsertIngestCheckpoint fences asynchronous tracker flushes. Old workers may
// still hold the same filter identity after a retention-only policy change.
func (r *LifecycleRehearsal) UpsertIngestCheckpoint(ctx context.Context, checkpoint model.IngestCheckpoint) error {
	if !r.liveCheckpointScope(checkpoint.Mode, checkpoint.FilterGroup) {
		return errors.New("checkpoint is outside the rehearsal live subscription")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return pgx.BeginFunc(ctx, r.store.pool, func(tx pgx.Tx) error {
		if _, err := r.readGeneration(ctx, tx, false); err != nil {
			return err
		}
		return upsertIngestCheckpoint(ctx, tx, checkpoint)
	})
}
