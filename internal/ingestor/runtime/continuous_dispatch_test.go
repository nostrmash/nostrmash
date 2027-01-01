package runtime

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// All sources keep their current frame in place. The only queue here is the
// runtime's FIFO of blocked receivers on the grant channel.
func TestDispatchDoesNotBankBusyOrIdleTicks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ticks := make(chan time.Time)
		grants := make(chan struct{})
		g := continuousAdmission{slot: make(chan struct{}, 1), grants: grants}
		go g.dispatch(ctx, ticks, grants)
		tick := func() { ticks <- time.Now(); synctest.Wait() }
		tick()
		if len(g.slot) != 0 {
			t.Fatal("writer occupied while idle")
		}
		order := make(chan int, 21)
		for i := range 21 {
			waiter, stop := context.WithCancel(ctx)
			defer stop()
			go func() {
				select {
				case <-waiter.Done():
					return
				case _, ok := <-grants:
					if ok {
						order <- i
					}
				}
			}()
			synctest.Wait()
			if i == 3 {
				stop()
				synctest.Wait()
			}
		}
		for i := range 21 {
			if i == 3 {
				continue
			}
			if len(g.slot) != 0 || len(order) != 0 {
				t.Fatalf("prefetched credit or slot before turn %d", i)
			}
			tick()
			if len(order) != 1 || <-order != i || len(g.slot) != 1 {
				t.Fatalf("lost FIFO or concurrent execution at %d", i)
			}
			tick()
			<-g.slot
			synctest.Wait()
		}
		cancel()
		synctest.Wait()
		if _, open := <-grants; open {
			t.Fatal("dispatch leaked after shutdown")
		}
	})
}

// Compare the old slot-first order with the real dispatcher at equal offer.
// This is a closed-loop execution model, not an HTTP or storage benchmark.
func TestDispatchMixedReplay(t *testing.T) {
	for _, legacy := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			grants := make(chan struct{})
			g := continuousAdmission{grants: grants, slot: make(chan struct{}, 1)}
			if !legacy {
				go g.dispatch(ctx, ticker.C, grants)
			}
			var count [8]int
			var wait, occupied time.Duration
			var active int
			for lane := range 8 {
				go func() {
					for n := 0; ctx.Err() == nil; n++ {
						if lane == 6 {
							time.Sleep(600 * time.Millisecond)
						}
						if lane == 7 {
							time.Sleep(1200 * time.Millisecond)
						}
						started := time.Now()
						if ctx.Err() != nil {
							return
						}
						if legacy {
							select {
							case g.slot <- struct{}{}:
							case <-ctx.Done():
								return
							}
							held := time.Now()
							select {
							case <-ticker.C:
							case <-ctx.Done():
								<-g.slot
								return
							}
							occupied += time.Since(held)
						} else {
							select {
							case _, ok := <-grants:
								if !ok {
									return
								}
							case <-ctx.Done():
								return
							}
						}
						active++
						if active != 1 {
							t.Error("writer overlap")
						}
						wait += time.Since(started)
						count[lane]++
						if lane == 0 && n == 50 {
							time.Sleep(170 * time.Millisecond)
						} else {
							time.Sleep(4 * time.Millisecond)
						}
						active--
						<-g.slot
					}
				}()
				synctest.Wait()
			}
			time.Sleep(120*time.Second + 50*time.Millisecond)
			cancel()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			total := 0
			for _, c := range count {
				total += c
				if c == 0 {
					t.Fatal("starved source")
				}
			}
			if total > 1200 || total < 1140 || (!legacy && occupied != 0) {
				t.Fatalf("invalid admitted count %d", total)
			}
			t.Logf("legacy=%t lanes=%v total=%d mean_wait=%v slot_pacing=%v", legacy, count, total, wait/time.Duration(total), occupied)
		})
	}
}

func TestDispatchRevocationAndRenewal(t *testing.T) {
	path := t.TempDir() + "/lease"
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ticks := make(chan time.Time)
		grants := make(chan struct{})
		g := continuousAdmission{slot: make(chan struct{}, 1), grants: grants, available: func() (uint64, error) { return continuousMinimumFree, nil }}
		g.config.ContinuousAdmission = path
		g.config.DatasetEpoch, g.config.AdmissionMountID, g.config.AdmissionPGSystemID = "fresh", "8:1", "42"
		set := func(ok bool) {
			writeContinuousLease(t, path, continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: time.Now(), Allow: &ok})
		}
		go g.dispatch(ctx, ticks, grants)
		set(true)
		done := make(chan error, 1)
		calls := 0
		handler := g.wrap(func(context.Context, string, []byte) error { calls++; return nil })
		go func() { done <- handler(ctx, "test", nil) }()
		synctest.Wait()
		set(false)
		ticks <- time.Now()
		synctest.Wait()
		if len(g.slot) != 0 || calls != 0 {
			t.Fatal("revoked work admitted")
		}
		set(true)
		time.Sleep(time.Second)
		synctest.Wait()
		if len(g.slot) != 0 || calls != 0 {
			t.Fatal("renewal reused tick")
		}
		ticks <- time.Now()
		if err := <-done; err != nil || calls != 1 || len(g.slot) != 0 {
			t.Fatalf("renewal failed: %v", err)
		}
	})
}

func TestDispatchCancellationDuringRecheck(t *testing.T) {
	path := t.TempDir() + "/lease"
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ticks := make(chan time.Time)
		grants := make(chan struct{})
		reads := 0
		g := continuousAdmission{slot: make(chan struct{}, 1), grants: grants, available: func() (uint64, error) {
			reads++
			if reads == 2 {
				cancel()
			}
			return continuousMinimumFree, nil
		}}
		g.config.ContinuousAdmission = path
		g.config.DatasetEpoch, g.config.AdmissionMountID, g.config.AdmissionPGSystemID = "fresh", "8:1", "42"
		ok := true
		writeContinuousLease(t, path, continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: time.Now(), Allow: &ok})
		go g.dispatch(ctx, ticks, grants)
		done := make(chan error, 1)
		calls := 0
		handle := g.wrap(func(context.Context, string, []byte) error { calls++; return nil })
		go func() { done <- handle(ctx, "test", nil) }()
		synctest.Wait()
		ticks <- time.Now()
		if err := <-done; err != context.Canceled || calls != 0 || len(g.slot) != 0 {
			t.Fatalf("canceled dispatch err=%v calls=%d slots=%d", err, calls, len(g.slot))
		}
	})
}

// Replay the same absolute arrival and cancellation times. Track actual
// occupied and executing intervals independently of the dispatch algorithm.
func TestDispatchFixedArrivals(t *testing.T) {
	type result struct {
		starts, completed, canceled int
		paced, busy                 time.Duration
	}
	run := func(legacy bool) result {
		var out result
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ticks := time.NewTicker(100 * time.Millisecond)
			defer ticks.Stop()
			grants := make(chan struct{})
			g := continuousAdmission{slot: make(chan struct{}, 1), grants: grants}
			if !legacy {
				go g.dispatch(ctx, ticks.C, grants)
			}
			var executing atomic.Bool
			var starts, completed, canceled atomic.Int32
			// Ten bursts. Each has 20 ordinary offers and a short-lived 21st
			// arrival. Every second burst has a handler that crosses a tick.
			for burst := range 10 {
				for lane := range 21 {
					wait := time.Duration(burst)*2500*time.Millisecond + time.Duration(lane+1)*time.Millisecond
					go func() {
						time.Sleep(wait)
						timeout := 2400 * time.Millisecond
						if lane == 20 {
							timeout = 120 * time.Millisecond
						}
						req, stop := context.WithTimeout(ctx, timeout)
						defer stop()
						if legacy {
							select {
							case g.slot <- struct{}{}:
							case <-req.Done():
								canceled.Add(1)
								return
							}
							select {
							case <-ticks.C:
							case <-req.Done():
								<-g.slot
								canceled.Add(1)
								return
							}
						} else {
							select {
							case <-grants:
							case <-req.Done():
								canceled.Add(1)
								return
							}
						}
						starts.Add(1)
						executing.Store(true)
						if lane == 0 && burst%2 == 1 {
							time.Sleep(145 * time.Millisecond)
						} else {
							time.Sleep(7 * time.Millisecond)
						}
						executing.Store(false)
						<-g.slot
						completed.Add(1)
					}()
				}
			}
			for range 25000 {
				time.Sleep(time.Millisecond)
				synctest.Wait()
				if len(g.slot) != 0 {
					if executing.Load() {
						out.busy += time.Millisecond
					} else {
						out.paced += time.Millisecond
					}
				}
			}
			cancel()
			synctest.Wait()
			if len(g.slot) != 0 {
				t.Fatal("writer leak")
			}
			out.starts, out.completed, out.canceled = int(starts.Load()), int(completed.Load()), int(canceled.Load())
		})
		return out
	}
	before, after := run(true), run(false)
	t.Logf("legacy=%+v coordinated=%+v time units ns", before, after)
	if before.completed != 200 || after.completed != before.completed || after.starts != after.completed || after.canceled != 10 || before.canceled != after.canceled || before.paced <= 0 || after.paced != 0 || before.busy != after.busy {
		t.Fatal("fixed-arrival execution changed")
	}
}
