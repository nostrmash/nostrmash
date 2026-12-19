package lifecycle

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type ServingGeneration struct {
	Generation uint64
	Digest     string
	Preset     Preset
}

type servingGenerationKey struct{}

func WithServingGeneration(ctx context.Context, policy Effective) context.Context {
	return context.WithValue(ctx, servingGenerationKey{}, ServingGeneration{policy.Generation, policy.Digest, policy.Preset})
}

func ServingFromContext(ctx context.Context) (ServingGeneration, bool) {
	bound, ok := ctx.Value(servingGenerationKey{}).(ServingGeneration)
	return bound, ok
}

// BindServingTransaction fences a projection, repair or maintenance writer
// to the manifest verified at process startup. Legacy uses its existing path.
func BindServingTransaction(ctx context.Context, tx pgx.Tx) error {
	bound, ok := ServingFromContext(ctx)
	if !ok || bound.Generation == 0 {
		return nil
	}
	var matches bool
	if err := tx.QueryRow(ctx, `SELECT generation=$1 AND digest IS NOT DISTINCT FROM $2
		FROM lifecycle_claim_canonical_write()`, bound.Generation, bound.Digest).Scan(&matches); err != nil {
		return fmt.Errorf("bind serving lifecycle transaction: %w", err)
	}
	if !matches {
		return errors.New("serving lifecycle writer has a stale generation")
	}
	return nil
}

type servingBeginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

func BeginServingTx(ctx context.Context, pool servingBeginner) (pgx.Tx, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if err := BindServingTransaction(ctx, tx); err != nil {
		_ = tx.Rollback(ctx)
		return nil, err
	}
	return tx, nil
}

// ExecServing keeps the single-statement path for Legacy. An active policy
// holds the transaction fence until the same statement commits.
func ExecServing(ctx context.Context, pool interface {
	servingBeginner
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, statement string, args ...any) (pgconn.CommandTag, error) {
	if serving, ok := ServingFromContext(ctx); !ok || serving.Generation == 0 {
		return pool.Exec(ctx, statement, args...)
	}
	tx, err := BeginServingTx(ctx, pool)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, statement, args...)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return tag, tx.Commit(ctx)
}
