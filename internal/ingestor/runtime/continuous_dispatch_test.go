package runtime

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestFairGuardedAdmissionWorkload(t *testing.T) {
	startDispatch := func(ctx context.Context, guard *continuousAdmission) {
		guard.dispatch = newContinuousDispatch(guard)
		go guard.dispatch.run(ctx)
	}
	t.Run("sustained", func(t *testing.T) {
		assertGuardedClassProgress(t, runGuardedAdmissionWorkload(t, startDispatch, false))
	})
	t.Run("restored_primary_bursts", func(t *testing.T) {
		runGuardedAdmissionWorkload(t, nil, true)
	})
	t.Run("fair_primary_bursts", func(t *testing.T) {
		assertGuardedClassProgress(t, runGuardedAdmissionWorkload(t, startDispatch, true))
	})
}

func assertGuardedClassProgress(t *testing.T, results map[readmodel.AdmissionWorkload]guardedWorkloadRow) {
	t.Helper()
	for _, class := range []readmodel.AdmissionWorkload{
		readmodel.AdmissionPrimaryNote, readmodel.AdmissionPrimaryProfile,
		readmodel.AdmissionDeferredNote, readmodel.AdmissionProfileRefresh,
	} {
		if results[class].completed == 0 {
			t.Errorf("no canonical progress for %s under sustained live demand", class)
		}
	}
}

func TestDispatchCancellationAndReceiptBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &continuousAdmission{slot: make(chan struct{}, 1)}
		d := newContinuousDispatch(g)
		ctx, cancel := context.WithCancel(t.Context())
		finished := make(chan error, 1)
		go func() { finished <- d.acquire(ctx, dispatchProfile) }()
		synctest.Wait()
		if len(g.slot) != 0 {
			t.Fatal("waiting for a token reserved a write slot")
		}
		cancel()
		if err := <-finished; err != context.Canceled {
			t.Fatalf("caller cancellation returned %v", err)
		}
		if d.count != 0 || len(g.slot) != 0 {
			t.Fatal("canceled waiter retained an admission resource")
		}
		nearExpiry, stop := context.WithTimeout(t.Context(), minDeferredDispatchBudget-time.Millisecond)
		defer stop()
		if err := d.acquire(nearExpiry, dispatchDeferred); err != context.DeadlineExceeded {
			t.Fatalf("near-expiry deferred work returned %v", err)
		}
	})
}
