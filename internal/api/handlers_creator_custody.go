package api

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type creatorEvidenceRehearsal interface {
	OwnsPool(*pgxpool.Pool) bool
	FenceCreatorEvidence(context.Context, pgx.Tx) error
}

// WithCreatorEvidenceRehearsal binds the existing creator capture endpoints
// to their disposable lifecycle authority. Their replay targets already own
// the signed sources and expire on the existing correction clock.
func (h Handlers) WithCreatorEvidenceRehearsal(trial creatorEvidenceRehearsal) (Handlers, error) {
	if h.pool == nil || trial == nil || !trial.OwnsPool(h.pool) {
		return Handlers{}, errors.New("creator evidence rehearsal requires its own capture pool")
	}
	h.creatorEvidenceRehearsal = trial
	return h, nil
}

func (h Handlers) capturePostAge(ctx context.Context, args ...any) (pgconn.CommandTag, error) {
	if h.creatorEvidenceRehearsal == nil {
		return h.pool.Exec(ctx, creatorPostAgeCapture, args...)
	}
	var result pgconn.CommandTag
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := h.creatorEvidenceRehearsal.FenceCreatorEvidence(ctx, tx); err != nil {
			return err
		}
		var err error
		result, err = tx.Exec(ctx, creatorPostAgeCapture, args...)
		return err
	})
	return result, err
}
