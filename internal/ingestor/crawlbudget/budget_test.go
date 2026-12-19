package crawlbudget

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLeaseIsFiniteAndBoundToOneProcess(t *testing.T) {
	now := time.Now()
	lease := Lease{"first", now.Add(time.Hour), Resources{2, 4, 800, 200, 0, 0}}
	if _, err := New(t.Context(), "after-restart", lease, now); !errors.Is(err, ErrStopped) {
		t.Fatal("restart reused permit", err)
	}
	guard, err := New(t.Context(), "first", lease, now)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	pressure := Pressure{HealthyUntil: now.Add(time.Minute), Safe: true}
	ctx, cancel, err := guard.Reserve(pressure, Resources{1, 3, 500, 140, 0, 0}, now)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || !deadline.Equal(pressure.HealthyUntil) {
		t.Fatalf("unexpected heartbeat deadline %v", deadline)
	}
	if _, _, err := guard.Reserve(pressure, Resources{1, 2, 100, 40, 0, 0}, now); !errors.Is(err, ErrStopped) {
		t.Fatal("request cap did not stop dispatch", err)
	}
	if ctx.Err() == nil {
		t.Fatal("hard stop did not cancel in-flight context")
	}
}

func TestPressureStopRequiresExplicitReauthorization(t *testing.T) {
	now := time.Now()
	for _, pressure := range []Pressure{
		{HealthyUntil: now, Safe: true}, {HealthyUntil: now.Add(time.Minute), Safe: false}, {},
	} {
		guard, err := New(t.Context(), "p", Lease{"p", now.Add(time.Hour), Resources{2, 4, 800, 200, 0, 0}}, now)
		if err != nil {
			t.Fatal(err)
		}
		guard.Observe(pressure, now)
		if _, _, err := guard.Reserve(Pressure{HealthyUntil: now.Add(time.Minute), Safe: true}, Resources{1, 1, 400, 50, 0, 0}, now); !errors.Is(err, ErrStopped) {
			t.Fatal("hard stop incorrectly resumed on healthy telemetry", err)
		}
		guard.Close()
	}
}

func TestConcurrentReservationsCannotOverspend(t *testing.T) {
	now := time.Now()
	guard, err := New(t.Context(), "p", Lease{"p", now.Add(time.Hour), Resources{2, 2, 800, 200, 0, 0}}, now)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	var done sync.WaitGroup
	var admitted atomic.Int32
	for range 20 {
		done.Go(func() {
			_, cancel, err := guard.Reserve(Pressure{HealthyUntil: now.Add(time.Minute), Safe: true}, Resources{1, 1, 400, 100, 0, 0}, now)
			if err == nil {
				admitted.Add(1)
				cancel()
			}
		})
	}
	done.Wait()
	if admitted.Load() != 2 {
		t.Fatalf("admitted %d reservations, expected the exact cap of 2", admitted.Load())
	}
}

func TestExpiredLeaseRejectsEvenFreshTelemetry(t *testing.T) {
	now := time.Now()
	guard, err := New(t.Context(), "p", Lease{"p", now.Add(time.Minute), Resources{2, 2, 800, 200, 0, 0}}, now)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	if _, _, err := guard.Reserve(Pressure{HealthyUntil: now.Add(time.Hour), Safe: true}, Resources{1, 1, 10, 20, 0, 0}, now.Add(time.Minute)); !errors.Is(err, ErrStopped) {
		t.Fatal("expired lease admitted a batch", err)
	}
}

func TestLateHeartbeatCannotRenewAStaleLease(t *testing.T) {
	now := time.Now()
	guard, err := New(t.Context(), "p", Lease{"p", now.Add(time.Hour), Resources{2, 4, 800, 200, 0, 0}}, now)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	_, cancel, err := guard.Reserve(Pressure{HealthyUntil: now.Add(time.Minute), Safe: true}, Resources{1, 1, 10, 20, 0, 0}, now)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, _, err := guard.Reserve(Pressure{HealthyUntil: now.Add(2 * time.Minute), Safe: true}, Resources{1, 1, 10, 20, 0, 0}, now.Add(time.Minute)); !errors.Is(err, ErrStopped) {
		t.Fatal("renewing after the previous telemetry expired resumed work", err)
	}
}

func TestSuspensionCancelsWorkAndResumesWithoutRefillingTheGrant(t *testing.T) {
	now := time.Now()
	attempt := Resources{1, 1, 400, 50, 1, 100}
	maximum := Resources{2, 2, 800, 100, 2, 200}
	lease := Lease{"p", now.Add(time.Minute), maximum}
	guard, err := New(t.Context(), "p", lease, now)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	safe := Pressure{HealthyUntil: now.Add(time.Minute), Safe: true}
	first, cancel, err := guard.Reserve(safe, attempt, now)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	suspended := Pressure{HealthyUntil: safe.HealthyUntil, Suspended: true}
	guard.Observe(suspended, now)
	if first.Err() == nil {
		t.Fatal("suspension failed to cancel active work")
	}
	if _, _, err := guard.Reserve(suspended, attempt, now); !errors.Is(err, ErrStopped) {
		t.Fatal("a suspended grant dispatched", err)
	}
	_, cancel, err = guard.Reserve(safe, attempt, now.Add(30*time.Second))
	if err != nil {
		t.Fatal("same-grant recovery did not release its remaining reservation", err)
	}
	defer cancel()
	if _, _, err := guard.Reserve(safe, attempt, now.Add(30*time.Second)); !errors.Is(err, ErrStopped) {
		t.Fatal("pressure recovery refilled a spent grant", err)
	}
}
