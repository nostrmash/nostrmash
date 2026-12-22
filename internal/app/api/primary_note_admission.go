package appapi

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

const (
	primaryNoteAdmissionTimeout = 3 * time.Second
	maxPrimaryAdmissionWaiters  = 8
)

var errPrimaryAdmissionWaitersFull = errors.New("shared primary note admission has no free waiter")

// Only one primary write can run on the admission client. Allow a bounded
// number of callers with the exact same receipts to wait for its result.
type primaryNoteAdmission struct {
	note     store.GuardedNoteSource
	receipts []readmodel.RelayEventObservation
	waiters  int
	done     chan struct{}
	cancel   context.CancelFunc
	outcome  hydration.NoteAdmission
	err      error
}

func (r *noteRecovery) persistPrimary(ctx context.Context, note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) (hydration.NoteAdmission, bool, error) {
	if err := ctx.Err(); err != nil {
		return hydration.NoteAdmission{}, false, err
	}
	if err := r.ctx.Err(); err != nil {
		return hydration.NoteAdmission{}, false, err
	}
	receipts = r.approvedReceipts(receipts)
	if len(receipts) == 0 {
		metrics.IncNoteRecovery("foreground", "unapproved_source")
		return hydration.NoteAdmission{}, false, readmodel.ErrLookupReadThrough
	}
	r.mu.Lock()
	active := r.primary
	joined := active != nil
	if active == nil {
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), primaryNoteAdmissionTimeout)
		stop := context.AfterFunc(r.ctx, cancel)
		active = &primaryNoteAdmission{note: note, receipts: slices.Clone(receipts), done: make(chan struct{}), cancel: cancel}
		r.primary = active
		go r.finishPrimaryAdmission(work, stop, active)
	} else if active.note != note || !slices.EqualFunc(active.receipts, receipts, sameNoteReceipt) {
		r.mu.Unlock()
		// A different attributable receipt set must reach the writer on its
		// own. The existing client still enforces the single active write.
		outcome, err := r.persistApproved(ctx, note, receipts)
		return outcome, false, err
	} else if active.waiters == 0 || active.waiters >= maxPrimaryAdmissionWaiters {
		r.mu.Unlock()
		metrics.IncNoteRecovery("foreground", "shared_waiter_shed")
		return hydration.NoteAdmission{}, false, errPrimaryAdmissionWaitersFull
	}
	active.waiters++
	r.mu.Unlock()
	if joined {
		metrics.IncNoteRecovery("foreground", "shared_admission")
	}
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		active.waiters--
		if active.waiters == 0 {
			active.cancel()
		}
	}()
	select {
	case <-ctx.Done():
		return hydration.NoteAdmission{}, joined, ctx.Err()
	case <-active.done:
		return active.outcome, joined, active.err
	}
}

func (r *noteRecovery) finishPrimaryAdmission(ctx context.Context, stop func() bool, active *primaryNoteAdmission) {
	defer stop()
	defer active.cancel()
	active.outcome, active.err = r.persistApproved(ctx, active.note, active.receipts)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.primary = nil
	close(active.done)
}

func sameNoteReceipt(a, b readmodel.RelayEventObservation) bool {
	return a.RelayURL == b.RelayURL && a.ObservedAt.Equal(b.ObservedAt) && bytes.Equal(a.RawJSON, b.RawJSON)
}
