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
	noteRecoveryReadbackTimeout = 50 * time.Millisecond
)

type noteRecoveryTask struct {
	note     store.GuardedNoteSource
	receipts []readmodel.RelayEventObservation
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
	tasks    chan noteRecoveryTask
	mu       sync.Mutex
	pending  map[string]struct{}
	approved []string
	primary  *primaryNoteAdmission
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
	return r.persistApproved(ctx, note, receipts)
}

func (r *noteRecovery) persistApproved(ctx context.Context, note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
	outcome, err := r.write(ctx, note.ID, receipts)
	if !outcome.Present && hydration.AmbiguousLookupAdmission(err) {
		outcome, err = r.reconcileAdmission(ctx, note, err)
	}
	if outcome.Inserted {
		r.evidence.admitted(note.ID)
	} else if outcome.Present {
		r.evidence.record(note.ID, noteAlreadyLocal)
	}
	return outcome, err
}

func (r *noteRecovery) reconcileAdmission(ctx context.Context, note store.GuardedNoteSource, original error) (hydration.NoteAdmission, error) {
	workload := string(readmodel.AdmissionWorkloadFrom(ctx))
	if ctx.Err() != nil {
		metrics.IncLookupAdmission(workload, "reconcile", "unconfirmed")
		return hydration.NoteAdmission{}, original
	}
	check, cancel := context.WithTimeout(ctx, noteRecoveryReadbackTimeout)
	defer cancel()
	_, err := r.reader.GetEventRawByID(check, note.ID)
	switch {
	case err == nil:
		switch visibilityErr := checkPrimaryNoteReadThrough(check, r.reader, note); {
		case visibilityErr == nil:
			metrics.IncLookupAdmission(workload, "reconcile", "observed_local")
			return hydration.NoteAdmission{Present: true}, nil
		case errors.Is(visibilityErr, readmodel.ErrEventWithheld):
			metrics.IncLookupAdmission(workload, "reconcile", "withheld")
			return hydration.NoteAdmission{}, visibilityErr
		default:
			metrics.IncLookupAdmission(workload, "reconcile", "unconfirmed")
		}
	case errors.Is(err, readmodel.ErrNotFound):
		metrics.IncLookupAdmission(workload, "reconcile", "absent_at_check")
	default:
		metrics.IncLookupAdmission(workload, "reconcile", "unconfirmed")
	}
	return hydration.NoteAdmission{}, original
}

func (r *noteRecovery) enqueue(note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) {
	if r.tasks == nil {
		metrics.IncNoteRecovery("queue", "disabled")
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.pending[note.ID]; ok {
		metrics.IncNoteRecovery("queue", "duplicate")
		return
	}
	if r.ctx.Err() != nil || len(r.pending) >= noteRecoveryQueueLimit {
		metrics.IncNoteRecovery("queue", "shed")
		return
	}
	r.pending[note.ID] = struct{}{}
	r.evidence.record(note.ID, noteDeferred)
	r.tasks <- noteRecoveryTask{note: note, receipts: slices.Clone(r.approvedReceipts(receipts))}
	metrics.IncNoteRecovery("queue", "queued")
}

func (r *noteRecovery) run() {
	for {
		select {
		case <-r.ctx.Done():
			return
		case task := <-r.tasks:
			r.retry(task)
			r.mu.Lock()
			delete(r.pending, task.note.ID)
			r.mu.Unlock()
		}
	}
}

// Retry only the original recent receipts. Every attempt rechecks visibility
// and still goes through the ingestor's canonical write authority and quota.
func (r *noteRecovery) retry(task noteRecoveryTask) {
	for _, delay := range []time.Duration{250 * time.Millisecond, time.Second} {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-r.ctx.Done():
			timer.Stop()
			return
		}
		now := time.Now()
		receipts := slices.DeleteFunc(slices.Clone(task.receipts), func(receipt readmodel.RelayEventObservation) bool {
			return receipt.ObservedAt.IsZero() || receipt.ObservedAt.After(now) ||
				now.Sub(receipt.ObservedAt) >= noteRecoveryReceiptLifetime
		})
		if len(receipts) == 0 {
			metrics.IncNoteRecovery("retry", "expired_receipt")
			r.evidence.record(task.note.ID, noteAdmissionUnsuccessful)
			return
		}
		deadline := now.Add(noteRecoveryAttemptTimeout)
		for _, receipt := range receipts {
			if expires := receipt.ObservedAt.Add(noteRecoveryReceiptLifetime); expires.Before(deadline) {
				deadline = expires
			}
		}
		ctx, cancel := context.WithDeadline(readmodel.WithAdmissionWorkload(r.ctx, readmodel.AdmissionDeferredNote), deadline)
		_, err := r.reader.GetEventRawByID(ctx, task.note.ID)
		if err == nil {
			cancel()
			metrics.IncNoteRecovery("retry", "already_local")
			r.evidence.record(task.note.ID, noteAlreadyLocal)
			return
		}
		var outcome hydration.NoteAdmission
		if errors.Is(err, readmodel.ErrNotFound) {
			err = checkPrimaryNoteReadThrough(ctx, r.reader, task.note)
			if err == nil {
				outcome, err = r.persist(ctx, task.note, receipts)
			}
		}
		cancel()
		switch {
		case err == nil:
			metrics.IncNoteRecovery("retry", "admitted")
			return
		case errors.Is(err, readmodel.ErrEventWithheld):
			metrics.IncNoteRecovery("retry", "withheld")
			r.evidence.record(task.note.ID, noteWithheld)
			return
		case errors.Is(err, readmodel.ErrLookupOutsideRetention):
			metrics.IncNoteRecovery("retry", "outside_retention")
			r.evidence.record(task.note.ID, noteOutsideRetention)
			return
		case errors.Is(err, readmodel.ErrLookupReadThrough):
			metrics.IncNoteRecovery("retry", "read_through")
			r.evidence.record(task.note.ID, noteReadThrough)
			return
		case errors.Is(err, readmodel.ErrLookupTrustExcluded):
			metrics.IncNoteRecovery("retry", "trust_excluded")
			r.evidence.record(task.note.ID, noteTrustExcluded)
			return
		default:
			reason, transient := hydration.LookupAdmissionFailure(err)
			metrics.IncNoteRecovery("retry", reason)
			if outcome.Present {
				return
			}
			if !transient {
				r.evidence.record(task.note.ID, noteAdmissionUnsuccessful)
				return
			}
		}
	}
	metrics.IncNoteRecovery("retry", "exhausted")
	r.evidence.record(task.note.ID, noteAdmissionUnsuccessful)
}
