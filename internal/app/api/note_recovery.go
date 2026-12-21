package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

const (
	noteRecoveryQueueLimit = 16
	// The canonical event writer accepts receipts up to ten seconds old.
	noteRecoveryReceiptLifetime = 9 * time.Second
	noteRecoveryAttemptTimeout  = 2 * time.Second
	noteRecoveryMinimumBudget   = 500 * time.Millisecond
	noteRecoveryReceiptLimit    = 8
	noteRecoveryMaxAttempts     = 2
)

type noteRecoveryTask struct {
	note     store.GuardedNoteSource
	receipts []readmodel.RelayEventObservation
	readyAt  time.Time
	stopAt   time.Time
	attempts int
}

type noteRecoveryReader interface {
	guardedNoteReader
	GetEventRawByID(context.Context, string) (json.RawMessage, error)
}

type noteRecovery struct {
	ctx      context.Context
	reader   noteRecoveryReader
	write    func(context.Context, string, []readmodel.RelayEventObservation) (hydration.NoteAdmission, error)
	evidence *noteLookupEvidence
	wake     chan struct{}
	mu       sync.Mutex
	pending  map[string]*noteRecoveryTask
	approved []string
}

func (r *noteRecovery) approvedReceipts(receipts []readmodel.RelayEventObservation) []readmodel.RelayEventObservation {
	if len(r.approved) == 0 {
		return receipts
	}
	return slices.DeleteFunc(slices.Clone(receipts), func(receipt readmodel.RelayEventObservation) bool {
		return !slices.Contains(r.approved, receipt.RelayURL)
	})
}

func (r *noteRecovery) persist(ctx context.Context, note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
	receipts = r.approvedReceipts(receipts)
	if len(receipts) == 0 {
		metrics.IncNoteRecovery("foreground", "unapproved_source")
		return hydration.NoteAdmission{}, readmodel.ErrLookupReadThrough
	}
	outcome, err := r.write(ctx, note.ID, receipts)
	if outcome.Inserted {
		r.evidence.admitted(note.ID)
	}
	if hydration.AmbiguousAdmission(err) {
		return r.reconcile(ctx, note, err)
	}
	return outcome, err
}

func (r *noteRecovery) reconcile(ctx context.Context, note store.GuardedNoteSource, original error) (hydration.NoteAdmission, error) {
	if ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, noteRecoveryMinimumBudget)
		defer cancel()
		if _, err := r.reader.GetEventRawByID(check, note.ID); err == nil {
			switch err := checkPrimaryNoteReadThrough(check, r.reader, note); {
			case err == nil:
				metrics.IncLookupAdmission(string(readmodel.AdmissionWorkloadFrom(ctx)), "reconcile", "observed_local")
				return hydration.NoteAdmission{Present: true}, nil
			case errors.Is(err, readmodel.ErrEventWithheld):
				return hydration.NoteAdmission{}, err
			}
		}
	}
	metrics.IncLookupAdmission(string(readmodel.AdmissionWorkloadFrom(ctx)), "reconcile", "unconfirmed")
	return hydration.NoteAdmission{}, original
}

func (r *noteRecovery) enqueue(note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) {
	if r.wake == nil {
		metrics.IncNoteRecovery("queue", "disabled")
		r.evidence.record(note.ID, noteAdmissionUnsuccessful)
		return
	}
	now := time.Now()
	receipts = r.approvedReceipts(receipts)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return
	}
	if task := r.pending[note.ID]; task != nil {
		task.receipts = mergeFreshNoteReceipts(now, task.receipts, receipts)
		metrics.IncNoteRecovery("queue", "duplicate")
		r.signal()
		return
	}
	if len(r.pending) >= noteRecoveryQueueLimit {
		metrics.IncNoteRecovery("queue", "shed")
		r.evidence.record(note.ID, noteAdmissionUnsuccessful)
		return
	}
	receipts = mergeFreshNoteReceipts(now, nil, receipts)
	if len(receipts) == 0 {
		metrics.IncNoteRecovery("queue", "expired_receipt")
		r.evidence.record(note.ID, noteAdmissionUnsuccessful)
		return
	}
	r.pending[note.ID] = &noteRecoveryTask{
		note: note, receipts: receipts, readyAt: now.Add(250 * time.Millisecond), stopAt: now.Add(noteRecoveryReceiptLifetime),
	}
	metrics.IncNoteRecovery("queue", "queued")
	r.evidence.record(note.ID, noteDeferred)
	r.signal()
}

func (r *noteRecovery) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// A newer real observation of the same relay can replace an older one. The
// receipt timestamp itself and the task's original age limit are immutable.
func mergeFreshNoteReceipts(now time.Time, current, extra []readmodel.RelayEventObservation) []readmodel.RelayEventObservation {
	fresh := slices.DeleteFunc(slices.Clone(current), func(receipt readmodel.RelayEventObservation) bool {
		return !usableNoteReceipt(receipt, now)
	})
	for _, receipt := range extra {
		if !usableNoteReceipt(receipt, now) {
			continue
		}
		index := slices.IndexFunc(fresh, func(existing readmodel.RelayEventObservation) bool {
			return existing.RelayURL == receipt.RelayURL
		})
		switch {
		case index >= 0:
			if receipt.ObservedAt.After(fresh[index].ObservedAt) {
				fresh[index] = receipt
				metrics.IncNoteRecovery("queue", "newer_receipt")
			}
		case len(fresh) < noteRecoveryReceiptLimit:
			fresh = append(fresh, receipt)
		}
	}
	return fresh
}

func usableNoteReceipt(receipt readmodel.RelayEventObservation, now time.Time) bool {
	return !receipt.ObservedAt.IsZero() && !receipt.ObservedAt.After(now) &&
		receipt.ObservedAt.Add(noteRecoveryReceiptLifetime).Sub(now) >= noteRecoveryMinimumBudget
}

func (r *noteRecovery) run() {
	for r.ctx.Err() == nil {
		now := time.Now()
		task, wakeAt := r.next(now)
		if task != nil {
			r.finish(task.note.ID, r.attempt(*task, now))
			continue
		}
		var timer *time.Timer
		var timerC <-chan time.Time
		if !wakeAt.IsZero() {
			timer = time.NewTimer(max(0, time.Until(wakeAt)))
			timerC = timer.C
		}
		select {
		case <-r.ctx.Done():
		case <-r.wake:
		case <-timerC:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// The bounded queue is scanned once per wake. A backoff on one note does not
// block another. Among ready tasks, prefer the earliest viability deadline.
func (r *noteRecovery) next(now time.Time) (*noteRecoveryTask, time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var selected *noteRecoveryTask
	var deadline, wake time.Time
	for id, task := range r.pending {
		var latestValidUntil time.Time
		for _, receipt := range task.receipts {
			if usableNoteReceipt(receipt, now) {
				expires := receipt.ObservedAt.Add(noteRecoveryReceiptLifetime)
				if expires.After(latestValidUntil) {
					latestValidUntil = expires
				}
			}
		}
		if task.stopAt.Before(latestValidUntil) {
			latestValidUntil = task.stopAt
		}
		if latestValidUntil.Sub(now) <= noteRecoveryMinimumBudget {
			delete(r.pending, id)
			metrics.IncNoteRecovery("retry", "expired_receipt")
			r.evidence.record(id, noteAdmissionUnsuccessful)
			continue
		}
		if task.readyAt.After(now) {
			due := task.readyAt
			if expires := latestValidUntil.Add(-noteRecoveryMinimumBudget); expires.Before(due) {
				due = expires
			}
			if wake.IsZero() || due.Before(wake) {
				wake = due
			}
			continue
		}
		if selected == nil || latestValidUntil.Before(deadline) {
			selected = task
			deadline = latestValidUntil
		}
	}
	if selected == nil {
		return nil, wake
	}
	snapshot := *selected
	return &snapshot, wake
}

func maxNoteTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func (r *noteRecovery) finish(id string, retry bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	task := r.pending[id]
	if !retry {
		delete(r.pending, id)
		return
	}
	task.attempts++
	if task.attempts >= noteRecoveryMaxAttempts {
		delete(r.pending, id)
		metrics.IncNoteRecovery("retry", "exhausted")
		r.evidence.record(id, noteAdmissionUnsuccessful)
		return
	}
	task.readyAt = time.Now().Add(time.Second)
}

func (r *noteRecovery) attempt(task noteRecoveryTask, now time.Time) (retry bool) {
	receipts := slices.DeleteFunc(slices.Clone(task.receipts), func(receipt readmodel.RelayEventObservation) bool {
		return !usableNoteReceipt(receipt, now)
	})
	if len(receipts) == 0 {
		metrics.IncNoteRecovery("retry", "expired_receipt")
		return false
	}
	// The freshest receipt establishes the useful deadline. Older receipts
	// remain genuine, but the canonical writer still enforces their own age.
	var validUntil time.Time
	for _, receipt := range receipts {
		validUntil = maxNoteTime(validUntil, receipt.ObservedAt.Add(noteRecoveryReceiptLifetime))
	}
	deadline := now.Add(noteRecoveryAttemptTimeout)
	for _, limit := range []time.Time{task.stopAt, validUntil} {
		if limit.Before(deadline) {
			deadline = limit
		}
	}
	ctx, cancel := context.WithDeadline(readmodel.WithAdmissionWorkload(r.ctx, readmodel.AdmissionDeferredNote), deadline)
	defer cancel()
	if _, err := r.reader.GetEventRawByID(ctx, task.note.ID); !errors.Is(err, readmodel.ErrNotFound) {
		return r.observeNoteRetry(task.note.ID, hydration.NoteAdmission{Present: err == nil}, err)
	}
	if err := checkPrimaryNoteReadThrough(ctx, r.reader, task.note); err != nil {
		return r.observeNoteRetry(task.note.ID, hydration.NoteAdmission{}, err)
	}
	if time.Until(deadline) < noteRecoveryMinimumBudget {
		metrics.IncNoteRecovery("retry", "expired_receipt")
		return false
	}
	outcome, err := r.persist(ctx, task.note, receipts)
	return r.observeNoteRetry(task.note.ID, outcome, err)
}

func (r *noteRecovery) observeNoteRetry(id string, outcome hydration.NoteAdmission, err error) bool {
	switch {
	case err == nil:
		result := "already_local"
		if outcome.Inserted {
			result = "admitted"
		} else {
			r.evidence.record(id, noteAlreadyLocal)
		}
		metrics.IncNoteRecovery("retry", result)
	case errors.Is(err, readmodel.ErrEventWithheld):
		metrics.IncNoteRecovery("retry", "withheld")
		r.evidence.record(id, noteWithheld)
	case errors.Is(err, readmodel.ErrLookupTrustExcluded):
		metrics.IncNoteRecovery("retry", "trust_excluded")
		r.evidence.record(id, noteTrustExcluded)
	case errors.Is(err, readmodel.ErrLookupOutsideRetention):
		metrics.IncNoteRecovery("retry", "outside_retention")
		r.evidence.record(id, noteOutsideRetention)
	case errors.Is(err, readmodel.ErrLookupReadThrough):
		metrics.IncNoteRecovery("retry", "read_through")
		r.evidence.record(id, noteReadThrough)
	default:
		reason, transient := hydration.LookupAdmissionFailure(err)
		metrics.IncNoteRecovery("retry", reason)
		if !transient {
			r.evidence.record(id, noteAdmissionUnsuccessful)
		}
		return transient
	}
	return false
}
