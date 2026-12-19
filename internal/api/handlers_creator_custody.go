package api

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type creatorEvidenceAuthority interface {
	OwnsPool(*pgxpool.Pool) bool
	FenceCreatorEvidence(context.Context, pgx.Tx) error
}

// WithCreatorEvidenceAuthority binds the existing creator capture endpoints
// to their lifecycle authority. Their replay targets already own
// the signed sources and expire on the existing correction clock.
func (h Handlers) WithCreatorEvidenceAuthority(authority creatorEvidenceAuthority) (Handlers, error) {
	if h.pool == nil || authority == nil || !authority.OwnsPool(h.pool) {
		return Handlers{}, errors.New("creator evidence authority must use the capture pool")
	}
	h.creatorEvidenceAuthority = authority
	return h, nil
}

func (h Handlers) capturePostAge(ctx context.Context, args ...any) (pgconn.CommandTag, error) {
	if h.creatorEvidenceAuthority == nil {
		return h.pool.Exec(ctx, creatorPostAgeCapture, args...)
	}
	var result pgconn.CommandTag
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := h.creatorEvidenceAuthority.FenceCreatorEvidence(ctx, tx); err != nil {
			return err
		}
		var err error
		result, err = tx.Exec(ctx, creatorPostAgeCapture, args...)
		return err
	})
	return result, err
}
