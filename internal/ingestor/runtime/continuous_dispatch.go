package runtime

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type dispatchClass uint8

const (
	dispatchLive dispatchClass = iota
	dispatchNote
	dispatchProfile
	dispatchDeferred
	dispatchRefresh
	dispatchClasses

	// Each relay already holds at most one frame awaiting admission. The
	// guarded server and other bounded intake paths also share this limit.
	maxDispatchWaiters        = continuousMaxTotalRelays + 2
	minDeferredDispatchBudget = 50 * time.Millisecond
)

var dispatchOrder = [...]dispatchClass{
	dispatchLive, dispatchNote, dispatchLive, dispatchProfile,
	dispatchLive, dispatchDeferred, dispatchLive, dispatchRefresh,
}

var errDispatchQueueFull = errors.New("continuous admission waiter limit reached")

type continuousPermit struct {
	ctx     context.Context
	ready   chan struct{}
	granted bool
	err     error
}

// continuousDispatch is the sole consumer of the existing attempt ticker in
// this mode. Work remains with its original caller and consumes a write slot
// only on a dispatch tick. An idle class does not reserve a tick.
type continuousDispatch struct {
	guard   *continuousAdmission
	wake    chan struct{}
	stopped chan struct{}
	mu      sync.Mutex
	queues  [dispatchClasses][]*continuousPermit
	count   int
	next    int
}

func newContinuousDispatch(guard *continuousAdmission) *continuousDispatch {
	return &continuousDispatch{guard: guard, wake: make(chan struct{}, 1), stopped: make(chan struct{})}
}

func dispatchClassFor(workload readmodel.AdmissionWorkload) dispatchClass {
	switch workload {
	case readmodel.AdmissionPrimaryNote:
		return dispatchNote
	case readmodel.AdmissionPrimaryProfile:
		return dispatchProfile
	case readmodel.AdmissionDeferredNote:
		return dispatchDeferred
	case readmodel.AdmissionProfileRefresh, readmodel.AdmissionOtherNote:
		return dispatchRefresh
	default:
		return dispatchLive
	}
}

func (d *continuousDispatch) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *continuousDispatch) acquire(ctx context.Context, class dispatchClass) error {
	if err := dispatchContextError(ctx, class, time.Now()); err != nil {
		return err
	}
	permit := &continuousPermit{ctx: ctx, ready: make(chan struct{})}
	d.mu.Lock()
	if d.count >= maxDispatchWaiters {
		d.mu.Unlock()
		return errDispatchQueueFull
	}
	d.queues[class] = append(d.queues[class], permit)
	d.count++
	d.mu.Unlock()
	d.signal()
	select {
	case <-permit.ready:
		return permit.err
	case <-ctx.Done():
		d.withdraw(class, permit)
		return ctx.Err()
	case <-d.stopped:
		d.withdraw(class, permit)
		return context.Canceled
	}
}

func (d *continuousDispatch) withdraw(class dispatchClass, permit *continuousPermit) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if permit.granted {
		d.guard.releaseSlot()
		return
	}
	if i := slices.Index(d.queues[class], permit); i >= 0 {
		d.queues[class] = slices.Delete(d.queues[class], i, i+1)
		d.count--
	}
}

func (d *continuousDispatch) run(ctx context.Context) {
	defer close(d.stopped)
	for ctx.Err() == nil {
		d.mu.Lock()
		var ticks <-chan time.Time
		if d.count > 0 && len(d.guard.slot) < cap(d.guard.slot) {
			ticks = d.guard.attempts
		}
		d.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-d.wake:
		case <-ticks:
			now := time.Now()
			if d.guard.check(now) == nil {
				d.grant(now)
			}
		}
	}
}

func (d *continuousDispatch) grant(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for offset := range dispatchOrder {
		index := (d.next + offset) % len(dispatchOrder)
		class := dispatchOrder[index]
		for len(d.queues[class]) > 0 {
			permit := d.queues[class][0]
			d.queues[class] = slices.Delete(d.queues[class], 0, 1)
			d.count--
			permit.err = dispatchContextError(permit.ctx, class, now)
			if permit.err == nil {
				d.guard.slot <- struct{}{}
				permit.granted = true
				d.next = (index + 1) % len(dispatchOrder)
			}
			close(permit.ready)
			if permit.granted {
				return
			}
		}
	}
}

func dispatchContextError(ctx context.Context, class dispatchClass, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if class == dispatchDeferred {
		if deadline, ok := ctx.Deadline(); ok && deadline.Sub(now) < minDeferredDispatchBudget {
			return context.DeadlineExceeded
		}
	}
	return nil
}
