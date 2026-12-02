package main

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/watchdog"
)

func TestWorkerHeartbeatUsesOldestEnabledPoolAndCombinedProgress(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	reporter := &workerHeartbeat{
		expected: 2,
		started:  now.Add(-time.Hour),
		pools:    make(map[string]func() watchdog.WorkerObservation),
	}
	healthy := watchdog.WorkerObservation{
		Completed: 21, LastLoop: now.Add(-time.Second), ClaimObserved: true, LastClaimOK: true,
	}
	stalled := watchdog.WorkerObservation{
		Completed: 50, LastLoop: now.Add(-5 * time.Minute), ClaimObserved: true, LastClaimOK: true,
		Inflight: 1, InflightSince: now.Add(-5 * time.Minute),
	}
	reporter.register("live", func() watchdog.WorkerObservation { return healthy })
	if _, ok := reporter.sample(now); ok {
		t.Fatal("heartbeat emitted before every enabled pool registered")
	}
	reporter.register("default", func() watchdog.WorkerObservation { return stalled })
	got, ok := reporter.sample(now)
	if !ok || got.Idle || got.LoopAt != stalled.LastLoop || got.Progress != "1799996400:71" {
		t.Fatalf("heartbeat hid a stalled pool: %+v", got)
	}
	stalled.Inflight = 0
	stalled.LastLoop, stalled.Completed = now, 51
	got, ok = reporter.sample(now)
	if !ok || !got.Idle || got.LoopAt != healthy.LastLoop || got.Progress != "1799996400:72" {
		t.Fatalf("heartbeat did not represent real recovery: %+v", got)
	}
}

func TestWorkerHeartbeatCannotReportRepeatedFailedClaimsAsFresh(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	reporter := &workerHeartbeat{
		expected: 1, started: now.Add(-time.Hour),
		pools: make(map[string]func() watchdog.WorkerObservation),
	}
	reporter.register("default", func() watchdog.WorkerObservation {
		return watchdog.WorkerObservation{ClaimFailed: true, ClaimObserved: true}
	})
	got, ok := reporter.sample(now)
	if !ok || got.Idle || got.LoopAt != reporter.started {
		t.Fatalf("heartbeat advanced on failed jobs: %+v", got)
	}
}
