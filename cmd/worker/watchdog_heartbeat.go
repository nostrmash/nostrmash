package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/watchdog"
)

// One process posts to one monitor ID. Keep the oldest pool's claim-loop
// timestamp so a healthy pool cannot overwrite evidence of a stalled pool.
type workerHeartbeat struct {
	mu       sync.Mutex
	pools    map[string]func() watchdog.WorkerObservation
	expected int
	started  time.Time
}

func startWorkerHeartbeat(ctx context.Context, cfg config.WorkerConfig) *workerHeartbeat {
	emitter := watchdog.FromEnv()
	if emitter == nil {
		return nil
	}
	reporter := &workerHeartbeat{
		pools:   make(map[string]func() watchdog.WorkerObservation),
		started: time.Now(),
	}
	for _, concurrency := range []int{cfg.Concurrency, cfg.LiveConcurrency, cfg.BackfillConcurrency} {
		if concurrency > 0 {
			reporter.expected++
		}
	}
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if sample, ok := reporter.sample(now); ok {
					emitter.Notify(ctx, sample)
				}
			}
		}
	}()
	return reporter
}

func (r *workerHeartbeat) register(pool string, observe func() watchdog.WorkerObservation) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pools[pool] = observe
}

func (r *workerHeartbeat) sample(now time.Time) (watchdog.Sample, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.pools) == 0 || len(r.pools) != r.expected {
		return watchdog.Sample{}, false
	}
	var sample watchdog.Sample
	var completed int64
	sample.Idle = true
	for _, observe := range r.pools {
		obs := observe()
		if obs.LastLoop.IsZero() {
			if !obs.ClaimObserved {
				return watchdog.Sample{}, false
			}
			// A pool that has never claimed successfully cannot acquire a
			// fresh timestamp through repeated failures.
			obs.LastLoop = r.started
		}
		obs.ProcessStarted, obs.Now = r.started, now
		pool, _ := watchdog.WorkerSample(obs)
		completed += obs.Completed
		sample.Idle = sample.Idle && pool.Idle
		if sample.LoopAt.IsZero() || pool.LoopAt.Before(sample.LoopAt) {
			sample.LoopAt = pool.LoopAt
		}
	}
	sample.Progress = fmt.Sprintf("%d:%d", r.started.Unix(), completed)
	return sample, true
}
