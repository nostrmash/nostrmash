package appapi

import (
	"context"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

const (
	noteRecoveryMinAttemptBudget = 250 * time.Millisecond
	noteRecoveryMaxAttempts      = 2
	noteRecoveryMaxReceipts      = 3
)

type readyNoteRecoveryTask struct {
	noteRecoveryTask
	readyAt  time.Time
	stopAt   time.Time
	attempts int
}

type readyNoteRecoveryQueue struct {
	tasks map[string]*readyNoteRecoveryTask
	wake  chan struct{}
}

func newReadyNoteRecoveryQueue() *readyNoteRecoveryQueue {
	return &readyNoteRecoveryQueue{tasks: make(map[string]*readyNoteRecoveryTask), wake: make(chan struct{}, 1)}
}

func (r *noteRecovery) enqueueReady(note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) {
	now := time.Now()
	receipts = r.approvedReceipts(receipts)
	q := r.readyQueue
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return
	}
	if pending := q.tasks[note.ID]; pending != nil {
		pending.receipts = mergeReadyNoteReceipts(now, pending.receipts, receipts)
		metrics.IncNoteRecovery("queue", "duplicate")
	} else if len(q.tasks) >= noteRecoveryQueueLimit {
		metrics.IncNoteRecovery("queue", "shed")
		return
	} else {
		receipts = mergeReadyNoteReceipts(now, nil, receipts)
		if len(receipts) == 0 {
			metrics.IncNoteRecovery("queue", "expired_receipt")
			return
		}
		q.tasks[note.ID] = &readyNoteRecoveryTask{
			noteRecoveryTask: noteRecoveryTask{note: note, receipts: receipts},
			readyAt:          now.Add(250 * time.Millisecond), stopAt: now.Add(noteRecoveryReceiptLifetime),
		}
		r.evidence.record(note.ID, noteDeferred)
		metrics.IncNoteRecovery("queue", "queued")
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func mergeReadyNoteReceipts(now time.Time, current, extra []readmodel.RelayEventObservation) []readmodel.RelayEventObservation {
	lastStart := now.Add(noteRecoveryMinAttemptBudget)
	stale := func(receipt readmodel.RelayEventObservation) bool {
		return receipt.ObservedAt.After(now) || !receipt.ObservedAt.Add(noteRecoveryReceiptLifetime).After(lastStart)
	}
	merged := slices.DeleteFunc(slices.Clone(current), stale)
	for _, receipt := range extra {
		if stale(receipt) {
			continue
		}
		i := slices.IndexFunc(merged, func(old readmodel.RelayEventObservation) bool { return receipt.RelayURL == old.RelayURL })
		if i >= 0 {
			if receipt.ObservedAt.After(merged[i].ObservedAt) {
				merged[i] = receipt
				metrics.IncNoteRecovery("queue", "newer_receipt")
			}
		} else if len(merged) < noteRecoveryMaxReceipts {
			merged = append(merged, receipt)
		}
	}
	return merged
}

func (r *noteRecovery) runReadyQueue() {
	for r.ctx.Err() == nil {
		task, wakeAt := r.nextReadyNote(time.Now())
		if task != nil {
			r.attemptReadyNote(*task, time.Now())
			continue
		}
		var timer *time.Timer
		var wake <-chan time.Time
		if !wakeAt.IsZero() {
			timer = time.NewTimer(time.Until(wakeAt))
			wake = timer.C
		}
		select {
		case <-r.ctx.Done():
		case <-r.readyQueue.wake:
		case <-wake:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (task readyNoteRecoveryTask) viableUntil() time.Time {
	var freshest time.Time
	for _, receipt := range task.receipts {
		if receipt.ObservedAt.After(freshest) {
			freshest = receipt.ObservedAt
		}
	}
	until := freshest.Add(noteRecoveryReceiptLifetime)
	if task.stopAt.Before(until) {
		return task.stopAt
	}
	return until
}

// Among work that is ready to run, give the oldest viable deadline the first
// opportunity. A task awaiting its backoff never blocks independent work.
func (r *noteRecovery) nextReadyNote(now time.Time) (*readyNoteRecoveryTask, time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var selected *readyNoteRecoveryTask
	var deadline, wake time.Time
	for id, task := range r.readyQueue.tasks {
		lastStart := task.viableUntil().Add(-noteRecoveryMinAttemptBudget)
		if !lastStart.After(now) || !lastStart.After(task.readyAt) {
			delete(r.readyQueue.tasks, id)
			metrics.IncNoteRecovery("retry", "expired_receipt")
			r.evidence.record(id, noteAdmissionUnsuccessful)
		} else if !task.readyAt.After(now) {
			if selected == nil || lastStart.Before(deadline) {
				selected, deadline = task, lastStart
			}
		} else if wake.IsZero() || task.readyAt.Before(wake) {
			wake = task.readyAt
		}
	}
	if selected != nil {
		snapshot := *selected
		return &snapshot, wake
	}
	return nil, wake
}

func (r *noteRecovery) attemptReadyNote(task readyNoteRecoveryTask, now time.Time) {
	until := task.viableUntil()
	deadline := now.Add(noteRecoveryAttemptTimeout)
	if until.Before(deadline) {
		deadline = until
	}
	// An older receipt must still be valid through the attempt. The canonical
	// writer continues to authenticate each original observation independently.
	receipts := slices.DeleteFunc(slices.Clone(task.receipts), func(receipt readmodel.RelayEventObservation) bool {
		return receipt.ObservedAt.Add(noteRecoveryReceiptLifetime).Before(deadline)
	})
	if deadline.Sub(now) < noteRecoveryMinAttemptBudget || len(receipts) == 0 {
		metrics.IncNoteRecovery("retry", "expired_receipt")
		r.evidence.record(task.note.ID, noteAdmissionUnsuccessful)
		r.finishReadyNote(task.note.ID, false)
		return
	}
	ctx, cancel := context.WithDeadline(readmodel.WithAdmissionWorkload(r.ctx, readmodel.AdmissionDeferredNote), deadline)
	outcome, err := r.writeDeferred(ctx, task.note, receipts)
	cancel()
	r.finishReadyNote(task.note.ID, r.observeDeferred(task.note.ID, outcome, err))
}

func (r *noteRecovery) finishReadyNote(id string, retry bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	task := r.readyQueue.tasks[id]
	task.attempts++
	if retry && task.attempts < noteRecoveryMaxAttempts {
		task.readyAt = time.Now().Add(time.Second)
		return
	}
	delete(r.readyQueue.tasks, id)
	if retry {
		metrics.IncNoteRecovery("retry", "exhausted")
		r.evidence.record(id, noteAdmissionUnsuccessful)
	}
}
