package replay

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

// Result is the deterministic replay outcome.
type Result struct {
	EntriesReplayed int
	JobsProcessed   int
	IngestCounters  live.Counters
}

// Runner replays payload fixtures through canonical ingest then drains jobs in deterministic order.
type Runner struct {
	log       *slog.Logger
	processor *live.Processor
	queue     *jobs.Queue
	handlers  *derivation.Handlers
	workerID  string
	legacy    *store.PostgresStore
}

type replayCanonicalStore struct{ *store.PostgresStore }

func (s replayCanonicalStore) InsertCanonicalEventWithResult(ctx context.Context, event model.Event, tags [][]string,
	relay string, seenAt time.Time) (store.CanonicalInsertResult, error) {
	return s.InsertBackfillEvent(ctx, event, tags, relay, seenAt)
}

func (s replayCanonicalStore) InsertEventRelayProvenance(ctx context.Context, eventID, relay string, seenAt time.Time, pubkey string) error {
	return s.InsertReplayProvenance(ctx, eventID, relay, seenAt, pubkey)
}

func (s replayCanonicalStore) RecordKindCensus(ctx context.Context, id, pubkey string, kind int, createdAt int64) (bool, error) {
	return s.RecordBackfillKindCensus(ctx, id, pubkey, kind, createdAt)
}

func NewRunner(log *slog.Logger, pool *pgxpool.Pool, validateOpts nostr.Options) (*Runner, error) {
	if pool == nil {
		return nil, fmt.Errorf("pool is required")
	}
	if log == nil {
		log = slog.Default()
	}
	eventStore := store.NewPostgresStore(pool)
	processor, err := live.NewProcessor(log, replayCanonicalStore{eventStore}, validateOpts)
	if err != nil {
		return nil, fmt.Errorf("new live processor: %w", err)
	}
	return &Runner{
		log:       log,
		processor: processor,
		queue:     jobs.NewQueue(pool),
		handlers:  derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{SurfaceAuthority: eventStore}),
		workerID:  "replay-runner",
		legacy:    eventStore,
	}, nil
}

// NewProposedLifecycleRunner uses the same fixture and job orchestration as
// ordinary replay. The proposal and installed disposable generation must agree
// before any fixture or job is processed.
func NewProposedLifecycleRunner(ctx context.Context, log *slog.Logger, pool *pgxpool.Pool, digest string) (*Runner, error) {
	runner, err := NewRunner(log, pool, nostr.Options{})
	if err != nil {
		return nil, err
	}
	authority, err := store.ReadLifecycleAuthority(ctx, pool)
	if err != nil {
		return nil, err
	}
	if digest == "" || authority.Proposed == nil || authority.Proposed.Digest != digest {
		return nil, store.ErrLifecycleProposalChanged
	}
	trial, err := store.NewPostgresStore(pool).OpenProposedLifecycleRehearsal(ctx, authority.Proposed.LifecycleProposalRef)
	if err != nil {
		return nil, err
	}
	handlers, err := runner.handlers.WithSurfaceLifecycleRehearsal(trial)
	if err != nil {
		return nil, err
	}
	handlers, err = handlers.WithReportEvidenceRehearsal(trial)
	if err != nil {
		return nil, err
	}
	runner.handlers = handlers
	runner.legacy = nil
	runner.processor.SetLifecycleRehearsal(trial, nil)
	return runner, nil
}

func (r *Runner) ReplayFixturePath(ctx context.Context, fixturePath string) (Result, error) {
	fixture, err := LoadFixture(fixturePath)
	if err != nil {
		return Result{}, err
	}
	return r.Replay(ctx, fixture)
}

func (r *Runner) Replay(ctx context.Context, fixture Fixture) (Result, error) {
	if r == nil || r.processor == nil || r.queue == nil || r.handlers == nil {
		return Result{}, fmt.Errorf("replay runner is not initialized")
	}
	if len(fixture.Entries) == 0 || len(fixture.Entries) > maximumReplayEntries {
		return Result{}, fmt.Errorf("fixture must contain between 1 and %d entries", maximumReplayEntries)
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if r.legacy == nil {
		return r.replay(ctx, fixture)
	}
	var result Result
	err := r.legacy.WithLegacyReplayScope(ctx, func(ctx context.Context) error {
		var err error
		result, err = r.replay(ctx, fixture)
		return err
	})
	return result, err
}

func (r *Runner) replay(ctx context.Context, fixture Fixture) (Result, error) {
	bytes := 0
	for _, entry := range fixture.Entries {
		bytes += len(entry.Payload) + len(entry.RelayURL)
		if bytes > maximumReplayBytes {
			return Result{}, fmt.Errorf("fixture payloads exceed the replay byte limit")
		}
	}

	for idx, entry := range fixture.Entries {
		if err := r.processor.Handle(ctx, entry.RelayURL, entry.Payload); err != nil {
			return Result{}, fmt.Errorf("replay entry %d: %w", idx, err)
		}
	}

	jobsProcessed, err := r.drainJobs(ctx)
	if err != nil {
		return Result{}, err
	}

	snapshot := r.processor.Snapshot()
	r.log.Info(
		"replay_completed",
		"entries_replayed", len(fixture.Entries),
		"jobs_processed", jobsProcessed,
		"valid_total", snapshot.Valid,
		"duplicate_total", snapshot.Duplicate,
		"invalid_total", snapshot.Invalid,
	)
	return Result{
		EntriesReplayed: len(fixture.Entries),
		JobsProcessed:   jobsProcessed,
		IngestCounters:  snapshot,
	}, nil
}

// DrainJobs executes all available jobs in queue order with a single deterministic worker.
func (r *Runner) DrainJobs(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if r.legacy == nil {
		return r.drainJobs(ctx)
	}
	var processed int
	err := r.legacy.WithLegacyReplayScope(ctx, func(ctx context.Context) error {
		var err error
		processed, err = r.drainJobs(ctx)
		return err
	})
	return processed, err
}

func (r *Runner) drainJobs(ctx context.Context) (int, error) {
	processed := 0
	for {
		if ctx.Err() != nil {
			return processed, ctx.Err()
		}
		claimed, err := r.queue.ClaimAvailable(ctx, r.workerID, 1)
		if err != nil {
			return processed, fmt.Errorf("claim replay jobs: %w", err)
		}
		if len(claimed) == 0 {
			return processed, nil
		}

		job := claimed[0]
		err = derivation.ProcessJob(ctx, r.handlers, derivation.Job{
			JobType: job.JobType,
			Payload: job.Payload,
		})
		if err != nil {
			_, failErr := r.queue.FailJob(ctx, job.ID, r.workerID, err.Error(), 0*time.Second)
			if failErr != nil {
				return processed, fmt.Errorf("mark replay job failed id=%d: %w", job.ID, failErr)
			}
			return processed, fmt.Errorf("process replay job id=%d type=%s: %w", job.ID, strings.TrimSpace(job.JobType), err)
		}
		if err := r.queue.CompleteJob(ctx, job.ID, r.workerID); err != nil {
			return processed, fmt.Errorf("complete replay job id=%d: %w", job.ID, err)
		}
		processed++
	}
}
