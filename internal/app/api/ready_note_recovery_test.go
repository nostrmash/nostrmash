package appapi

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestReadyNoteQueueSkipsBackoffAndChoosesEarliestViableReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &noteRecovery{ctx: t.Context(), readyQueue: newReadyNoteRecoveryQueue(), evidence: newNoteLookupEvidence(nil)}
		now := time.Now()
		for i, id := range []string{"backoff", "oldest-viable", "newer", "expires-before-ready"} {
			observed := now.Add(-time.Duration(i) * time.Second)
			if id == "expires-before-ready" {
				observed = now.Add(-noteRecoveryReceiptLifetime + 300*time.Millisecond)
			}
			r.enqueue(store.GuardedNoteSource{ID: id}, []readmodel.RelayEventObservation{{ObservedAt: observed}})
		}
		// The older viable receipt should run first among ready tasks.
		r.readyQueue.tasks["oldest-viable"].receipts[0].ObservedAt = now.Add(-3 * time.Second)
		r.readyQueue.tasks["backoff"].readyAt = now.Add(time.Second)
		time.Sleep(250 * time.Millisecond)
		task, _ := r.nextReadyNote(time.Now())
		if task == nil || task.note.ID != "oldest-viable" {
			t.Fatalf("expected the first viable deadline, got %+v", task)
		}
		if _, present := r.readyQueue.tasks["expires-before-ready"]; present {
			t.Fatal("an unworkable receipt remained queued")
		}
		r.finishReadyNote(task.note.ID, true)
		task, _ = r.nextReadyNote(time.Now())
		if task == nil || task.note.ID != "newer" {
			t.Fatalf("backoff delayed unrelated ready work: %+v", task)
		}
	})
}

func TestReadyNoteQueueRetainsOriginalDeadlineWhenARealNewerReceiptArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		relay := "wss://approved.example"
		r := &noteRecovery{ctx: t.Context(), readyQueue: newReadyNoteRecoveryQueue(), evidence: newNoteLookupEvidence(nil),
			approved: []string{relay}}
		note := store.GuardedNoteSource{ID: "shared-note"}
		now := time.Now()
		r.enqueue(note, []readmodel.RelayEventObservation{{RelayURL: relay, ObservedAt: now.Add(-time.Second)}})
		originalLimit := r.readyQueue.tasks[note.ID].stopAt
		time.Sleep(300 * time.Millisecond)
		newer := time.Now()
		r.enqueue(note, []readmodel.RelayEventObservation{{RelayURL: relay, ObservedAt: newer},
			{RelayURL: "wss://unapproved.example", ObservedAt: newer}, {RelayURL: relay, ObservedAt: newer.Add(time.Second)}})
		task, _ := r.nextReadyNote(time.Now())
		if task == nil || !task.stopAt.Equal(originalLimit) || len(task.receipts) != 1 || !task.receipts[0].ObservedAt.Equal(newer) {
			t.Fatalf("original deadline or genuine newer receipt was lost: %+v", task)
		}
		r.reader = retryNoteReader{local: true}
		r.write = func(context.Context, string, []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
			t.Fatal("an already-local event attempted canonical admission again")
			return hydration.NoteAdmission{}, nil
		}
		r.attemptReadyNote(*task, time.Now())
		if len(r.readyQueue.tasks) != 0 {
			t.Fatal("a completed recovery remained queued")
		}
	})
}
