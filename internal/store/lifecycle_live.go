package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// LiveLifecycle binds a relay runner and its deferred checkpoint flushes to
// the same serving generation. Reconnects reuse this binding.
type LiveLifecycle struct {
	*PostgresStore
	expected LifecycleProposalRef
	policy   *lifecycle.Effective
	primary  string
	census   string
}

func (s *PostgresStore) OpenLiveLifecycle(ctx context.Context) (*LiveLifecycle, error) {
	a := &LiveLifecycle{PostgresStore: s}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		policy, _, err := claimCanonicalLifecycle(ctx, tx)
		if err != nil || policy == nil {
			return err
		}
		a.policy = policy
		a.expected = LifecycleProposalRef{Generation: policy.Generation, Digest: policy.Digest}
		a.primary, a.census, err = lifecycleLiveGroups(*policy)
		return err
	})
	if err != nil {
		return nil, err
	}
	return a, nil
}

func (a *LiveLifecycle) Subscription() (primary, census []int, primaryGroup, censusGroup string) {
	if a.policy == nil {
		return nil, nil, "", ""
	}
	return a.policy.PrimaryKinds(), a.policy.CensusKinds(), a.primary, a.census
}

func (a *LiveLifecycle) IntakeIntent(kind int) (lifecycle.Intent, bool) {
	if a.policy == nil {
		return "", false
	}
	return a.policy.AcquisitionIntent(lifecycle.Background, kind), true
}

func (a *LiveLifecycle) transaction(ctx context.Context, write func(pgx.Tx, *lifecycle.Effective, int64) error) error {
	return pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		policy, closed, err := claimExpectedLifecycle(ctx, tx, a.expected)
		if err != nil {
			return err
		}
		return write(tx, policy, closed)
	})
}

func (a *LiveLifecycle) ContactCrawlBinding() LifecycleProposalRef { return a.expected }

func (a *LiveLifecycle) InsertCanonicalEventWithResult(ctx context.Context, e model.Event, tags [][]string,
	relay string, seenAt time.Time) (result CanonicalInsertResult, err error) {
	started := time.Now()
	defer func() {
		metrics.ObserveDBOperation("insert_canonical_event", dbResultFromErr(err), time.Since(started))
	}()
	err = a.transaction(ctx, func(tx pgx.Tx, policy *lifecycle.Effective, closed int64) error {
		if e.Kind == 1 && (policy != nil || e.CreatedAt < closed) {
			visible, err := guardedNoteVisible(ctx, tx, e.ID, e.Pubkey, e.CreatedAt)
			if err != nil {
				return err
			}
			if !visible {
				return readmodel.ErrEventWithheld
			}
			if e.CreatedAt < closed {
				return insertEventRelayProvenance(ctx, tx, e.ID, relay, seenAt, e.Pubkey)
			}
		}
		if policy != nil {
			switch policy.AcquisitionIntent(lifecycle.Background, e.Kind) {
			case lifecycle.CanonicalCandidate:
			case lifecycle.CurrentCandidate:
				current, retained, err := lifecycleCurrentCandidate(ctx, tx, &nostr.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind, CreatedAt: e.CreatedAt, Tags: tags})
				if err != nil {
					return err
				}
				if !current {
					if retained {
						return insertEventRelayProvenance(ctx, tx, e.ID, relay, seenAt, e.Pubkey)
					}
					return readmodel.ErrEventWithheld
				}
			default:
				return readmodel.ErrEventWithheld
			}
		}
		var err error
		result, err = insertCanonicalEventTx(ctx, tx, e, tags, relay, seenAt, a.jobPublisher)
		return err
	})
	if errors.Is(err, ErrCachedSourceMissing) {
		return CanonicalInsertResult{}, readmodel.ErrEventWithheld
	}
	return result, err
}

func (a *LiveLifecycle) InsertEventRelayProvenance(ctx context.Context, id, relay string, observed time.Time, pubkey string) (err error) {
	started := time.Now()
	defer func() {
		metrics.ObserveDBOperation("insert_event_relay_provenance", dbResultFromErr(err), time.Since(started))
	}()
	return a.transaction(ctx, func(tx pgx.Tx, policy *lifecycle.Effective, _ int64) error {
		if policy != nil {
			var kind int
			var created int64
			err := tx.QueryRow(ctx, `SELECT kind,created_at FROM events WHERE id=$1 AND pubkey=$2`, id, pubkey).Scan(&kind, &created)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrCachedSourceMissing
			}
			if err != nil {
				return err
			}
			intent := policy.AcquisitionIntent(lifecycle.Background, kind)
			if intent != lifecycle.CanonicalCandidate && intent != lifecycle.CurrentCandidate {
				return readmodel.ErrEventWithheld
			}
			if kind == 1 {
				visible, err := guardedNoteVisible(ctx, tx, id, pubkey, created)
				if err != nil {
					return err
				}
				if !visible {
					return readmodel.ErrEventWithheld
				}
			}
		}
		return insertEventRelayProvenance(ctx, tx, id, relay, observed, pubkey)
	})
}

func (a *LiveLifecycle) RecordKindCensus(ctx context.Context, id, pubkey string, kind int, createdAt int64) (bool, error) {
	var inserted bool
	err := a.transaction(ctx, func(tx pgx.Tx, policy *lifecycle.Effective, _ int64) error {
		// Canonical note retirement does not close independent census coverage.
		// Authored-day lateness and deduplication are owned by the census writer.
		if policy != nil && policy.AcquisitionIntent(lifecycle.Background, kind) != lifecycle.CensusOnly {
			return readmodel.ErrEventWithheld
		}
		var err error
		inserted, err = recordKindCensusTx(ctx, tx, id, pubkey, kind, createdAt)
		return err
	})
	return inserted, err
}

func (a *LiveLifecycle) checkpointAllowed(mode, group string) bool {
	return mode == model.ModeLive && (a.policy == nil || group == a.primary || group == a.census)
}

func (a *LiveLifecycle) GetIngestCheckpoint(ctx context.Context, relay, mode, group string) (*model.IngestCheckpoint, error) {
	if !a.checkpointAllowed(mode, group) {
		return nil, ErrLifecycleGeneration
	}
	var checkpoint *model.IngestCheckpoint
	err := a.transaction(ctx, func(tx pgx.Tx, _ *lifecycle.Effective, _ int64) error {
		var err error
		checkpoint, err = getIngestCheckpoint(ctx, tx, relay, mode, group)
		return err
	})
	return checkpoint, err
}

func (a *LiveLifecycle) UpsertIngestCheckpoint(ctx context.Context, checkpoint model.IngestCheckpoint) error {
	if !a.checkpointAllowed(checkpoint.Mode, checkpoint.FilterGroup) {
		return ErrLifecycleGeneration
	}
	return a.transaction(ctx, func(tx pgx.Tx, _ *lifecycle.Effective, _ int64) error {
		return upsertIngestCheckpoint(ctx, tx, checkpoint)
	})
}

func (a *LiveLifecycle) SaveAnalyticsRelayCoverage(ctx context.Context, relay, group string, start, end time.Time) error {
	return a.transaction(ctx, func(tx pgx.Tx, policy *lifecycle.Effective, _ int64) error {
		const analyticsGroup = "default_v1"
		if policy == nil {
			if group != analyticsGroup {
				return ErrLifecycleGeneration
			}
		} else {
			if group != a.primary {
				return ErrLifecycleGeneration
			}
			// The weekly analytics reader's original coverage namespace
			// describes these canonical kinds. The split primary lane keeps
			// their acquisition scope and starts a fresh interval after EOSE.
			for _, kind := range []int{1, 5, 6, 7, 16, 1111, 9735} {
				if policy.AcquisitionIntent(lifecycle.Background, kind) != lifecycle.CanonicalCandidate {
					return ErrLifecycleGeneration
				}
			}
		}
		return saveAnalyticsRelayCoverage(ctx, tx, relay, analyticsGroup, start, end)
	})
}
