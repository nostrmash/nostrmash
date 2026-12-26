package runtime

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type guardedWorkloadRow struct {
	requested   int
	clientBusy  int
	quotaDenied int
	entered     int
	completed   int
	delays      []time.Duration
}

// Replay the same sustained demand against the restored implementation and
// historical scheduler. This uses the real continuous lease and writer path,
// with a deterministic approximation of request arrival and receipt quota.
func TestGuardedAdmissionWorkload(t *testing.T) {
	runGuardedAdmissionWorkload(t, nil, false)
}

func runGuardedAdmissionWorkload(t *testing.T, setup func(context.Context, *continuousAdmission), primaryBursts bool) map[readmodel.AdmissionWorkload]guardedWorkloadRow {
	t.Helper()
	path := filepath.Join(t.TempDir(), "admission.json")
	results := make(map[readmodel.AdmissionWorkload]guardedWorkloadRow)
	synctest.Test(t, func(t *testing.T) {
		const measure = 120 * time.Second
		const rate = 10
		const liveSources = 12
		ctx, cancel := context.WithTimeout(t.Context(), measure)
		defer cancel()
		ticker := time.NewTicker(time.Second / rate)
		defer ticker.Stop()
		guard := &continuousAdmission{
			config: config.IngestorRuntimeConfig{
				ContinuousAdmission: path, DatasetEpoch: "fixture", AdmissionMountID: "8:1", AdmissionPGSystemID: "42",
			},
			available: func() (uint64, error) { return continuousMinimumFree, nil },
			attempts:  ticker.C, slot: make(chan struct{}, 1),
		}
		allow := true
		startedAt := time.Now()
		lease := continuousLease{"fixture", "8:1", "42", startedAt, &allow}
		writeContinuousLease(t, path, lease)
		if setup != nil {
			setup(ctx, guard)
		}
		go func() {
			refresh := time.NewTicker(time.Second)
			defer refresh.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case now := <-refresh.C:
					lease.ObservedAt = now
					// Simulate temporary resource holds without changing write rate.
					allow = (now.Sub(startedAt)/time.Second)%40 < 39
					writeContinuousLease(t, path, lease)
				}
			}
		}()

		var mu sync.Mutex
		workloads := map[readmodel.AdmissionWorkload]*guardedWorkloadRow{
			"": {}, readmodel.AdmissionPrimaryNote: {}, readmodel.AdmissionPrimaryProfile: {},
			readmodel.AdmissionProfileRefresh: {}, readmodel.AdmissionDeferredNote: {},
		}
		var receiptWindow [3]time.Time
		nextReceipt := 0
		lookupClient := make(chan struct{}, 1)
		attempt := func(class readmodel.AdmissionWorkload, lifetime time.Duration) {
			started := time.Now()
			mu.Lock()
			row := workloads[class]
			row.requested++
			mu.Unlock()
			if class != "" {
				select {
				case lookupClient <- struct{}{}:
					defer func() { <-lookupClient }()
				default:
					mu.Lock()
					row.clientBusy++
					mu.Unlock()
					return
				}
				// Production consumes a receipt-window position before the
				// continuous scheduler runs. Keep that ordering in both cases.
				if started.Sub(receiptWindow[nextReceipt]) < 3*time.Second {
					mu.Lock()
					row.quotaDenied++
					mu.Unlock()
					return
				}
				receiptWindow[nextReceipt] = started
				nextReceipt = (nextReceipt + 1) % len(receiptWindow)
			}
			callCtx, stop := context.WithTimeout(readmodel.WithAdmissionWorkload(ctx, class), lifetime)
			defer stop()
			lane := "configured"
			if class != "" {
				lane = "hydration"
			}
			write := guard.wrapLane(func(ctx context.Context, _ string, _ []byte) error {
				mu.Lock()
				row.entered++
				row.delays = append(row.delays, time.Since(started))
				mu.Unlock()
				transaction := time.NewTimer(25 * time.Millisecond)
				defer transaction.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-transaction.C:
					mu.Lock()
					row.completed++
					mu.Unlock()
					return nil
				}
			}, func(string) string { return lane })
			_ = write(callCtx, "wss://fixture.example", nil)
		}
		for i := 0; i < liveSources; i++ {
			go func() {
				for ctx.Err() == nil {
					attempt("", measure)
				}
			}()
		}
		for _, stream := range []struct {
			class    readmodel.AdmissionWorkload
			interval time.Duration
			lifetime time.Duration
		}{
			{readmodel.AdmissionPrimaryNote, 2600 * time.Millisecond, 3 * time.Second},
			{readmodel.AdmissionPrimaryProfile, 4300 * time.Millisecond, 3 * time.Second},
			{readmodel.AdmissionProfileRefresh, 17500 * time.Millisecond, 3 * time.Second},
			{readmodel.AdmissionDeferredNote, 2350 * time.Millisecond, 2 * time.Second},
			{readmodel.AdmissionDeferredNote, 8107 * time.Millisecond, 80 * time.Millisecond},
		} {
			go func() {
				cadence := time.NewTicker(stream.interval)
				defer cadence.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-cadence.C:
						if primaryBursts && stream.class == readmodel.AdmissionPrimaryNote {
							// These are distinct notes after compatible same-note
							// callers share their write on the API side. Exercise
							// guarded contention at three arrivals within 110ms.
							for _, delay := range []time.Duration{0, 30 * time.Millisecond, 110 * time.Millisecond} {
								go func() {
									time.Sleep(delay)
									if ctx.Err() == nil {
										attempt(stream.class, stream.lifetime)
									}
								}()
							}
							continue
						}
						attempt(stream.class, stream.lifetime)
					}
				}
			}()
		}
		<-ctx.Done()
		synctest.Wait()
		var events int
		for _, class := range []readmodel.AdmissionWorkload{"", readmodel.AdmissionPrimaryNote, readmodel.AdmissionPrimaryProfile,
			readmodel.AdmissionProfileRefresh, readmodel.AdmissionDeferredNote} {
			row := workloads[class]
			results[class] = *row
			slices.Sort(row.delays)
			var p95 time.Duration
			if n := len(row.delays); n > 0 {
				p95 = row.delays[(n-1)*95/100]
			}
			t.Logf("%q requested=%d client_busy=%d quota_denied=%d entered=%d complete=%d p95=%s",
				class, row.requested, row.clientBusy, row.quotaDenied, row.entered, row.completed, p95)
			events += row.entered
		}
		if events > int(measure/time.Second)*rate || workloads[""].completed < 900 {
			t.Fatalf("shared rate or useful live progress violated: %d dispatches, %d live completions", events, workloads[""].completed)
		}
	})
	return results
}
