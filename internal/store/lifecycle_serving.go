package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

var servingBarrierRelations = []string{
	"events", "event_relays", "event_references", "ingest_checkpoints", "kind_census_events",
	"replaceable_state", "contact_lists_latest", "follower_edges", "search_documents", "pending_meilisearch_syncs",
}

func bindServingLifecycle(ctx context.Context, pool *pgxpool.Pool, requested lifecycle.Effective, pin string) (context.Context, error) {
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var generation uint64
	if err := pool.QueryRow(check, `SELECT active_generation FROM lifecycle_policy_state WHERE singleton`).Scan(&generation); err != nil {
		return ctx, fmt.Errorf("read serving lifecycle authority: %w", err)
	}
	var hasHistoricalScope bool
	if err := pool.QueryRow(check, `SELECT to_regclass('historical_effect_scope') IS NOT NULL`).Scan(&hasHistoricalScope); err != nil {
		return ctx, fmt.Errorf("read historical serving scope: %w", err)
	}
	if hasHistoricalScope {
		var cutPending bool
		if err := pool.QueryRow(check, `SELECT EXISTS (SELECT FROM historical_effect_scope
			WHERE authority_from > (clock_timestamp() AT TIME ZONE 'UTC')::date)`).Scan(&cutPending); err != nil {
			return ctx, fmt.Errorf("verify historical serving cutoff: %w", err)
		}
		if cutPending {
			return ctx, errors.New("historical authority has been elected and the UTC serving cutoff is still pending")
		}
	}
	if generation == 0 {
		return lifecycle.WithServingGeneration(ctx, lifecycle.Effective{Preset: lifecycle.Legacy}), nil
	}
	if pin == "" {
		return ctx, checkActiveLifecycleGeneration(generation)
	}
	if requested.Generation != generation || requested.Digest != pin {
		return ctx, ErrLifecycleGeneration
	}
	if err := verifyBroadBalancedServing(requested); err != nil {
		return ctx, err
	}
	var applied *lifecycle.Effective
	err := pgx.BeginFunc(check, pool, func(tx pgx.Tx) error {
		var err error
		applied, _, err = claimExpectedLifecycle(check, tx, LifecycleProposalRef{Generation: generation, Digest: pin})
		if err != nil {
			return err
		}
		var count int
		if err := tx.QueryRow(check, `SELECT count(*) FROM unnest($1::text[]) AS names(name)
			JOIN pg_catalog.pg_trigger t ON t.tgrelid=to_regclass(names.name)
			WHERE t.tgname='lifecycle_write_barrier' AND t.tgenabled IN ('O','A')
			  AND t.tgfoid=to_regprocedure('require_active_lifecycle_writer()')`, servingBarrierRelations).Scan(&count); err != nil {
			return err
		}
		if count != len(servingBarrierRelations) {
			return errors.New("active lifecycle requires all serving writer barriers")
		}
		return nil
	})
	if err != nil {
		return ctx, err
	}
	return lifecycle.WithServingGeneration(ctx, *applied), nil
}

func verifyBroadBalancedServing(policy lifecycle.Effective) error {
	if _, err := policy.VerifiedCopy(); err != nil {
		return err
	}
	legacy, err := config.ResolveLifecyclePolicy(nil)
	if err != nil {
		return err
	}
	state := policy.State
	if policy.Version != lifecycle.StateConfigVersion || policy.Preset != lifecycle.Balanced ||
		!maps.Equal(policy.Acquisition, legacy.Acquisition) || !maps.Equal(policy.Features, legacy.Features) ||
		state == nil || state.Budget != nil || state.Profile.AcquireScope != lifecycle.BroadScope ||
		state.Profile.ProjectionScope != lifecycle.BroadScope || state.Graph.AcquireScope != lifecycle.BroadScope ||
		state.Graph.ProjectionScope != lifecycle.BroadScope {
		return errors.New("positive serving currently requires Balanced with baseline features, acquisition and broad state")
	}
	return nil
}
