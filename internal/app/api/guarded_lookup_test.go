package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

type noteVisibilityCheck func(context.Context, []store.GuardedNoteSource) (map[string]bool, error)

func (f noteVisibilityCheck) GuardedNoteReadThrough(ctx context.Context, notes []store.GuardedNoteSource) (map[string]bool, error) {
	return f(ctx, notes)
}

func TestAdmitRecoveredPrimaryNoteUsesGuardedReadThrough(t *testing.T) {
	writerBusy := errors.New("writer busy")
	for _, tc := range []struct {
		name          string
		tags          [][]string
		noReceipt     bool
		visibleChecks int
		write         bool
		writeErr      error
		wantErr       error
	}{
		{name: "public note", visibleChecks: 2, write: true},
		{name: "protected note", tags: [][]string{{"-"}}, visibleChecks: 1},
		{name: "expired note", tags: [][]string{{"expiration", "1"}}, wantErr: readmodel.ErrEventWithheld},
		{name: "no attributable receipt", noReceipt: true, visibleChecks: 1},
		{name: "deletion evidence on first read", wantErr: readmodel.ErrEventWithheld},
		{name: "writer rejects visibility", visibleChecks: 1, write: true,
			writeErr: readmodel.ErrEventWithheld, wantErr: readmodel.ErrEventWithheld},
		{name: "writer allows read-through", visibleChecks: 2, write: true, writeErr: readmodel.ErrLookupReadThrough},
		{name: "busy writer and visible note", visibleChecks: 2, write: true, writeErr: writerBusy},
		{name: "deletion after confirmed admission", visibleChecks: 1, write: true, wantErr: readmodel.ErrEventWithheld},
		{name: "concurrent deletion while writer is busy", visibleChecks: 1, write: true,
			writeErr: writerBusy, wantErr: readmodel.ErrEventWithheld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			note := store.GuardedNoteSource{ID: "note"}
			raw := json.RawMessage(`{"id":"note","kind":1}`)
			observation := readmodel.ObservedEvent{RawJSON: raw}
			if !tc.noReceipt {
				observation.RelayObservations = []readmodel.RelayEventObservation{{RawJSON: raw}}
			}
			checks, writes := 0, 0
			reader := noteVisibilityCheck(func(_ context.Context, items []store.GuardedNoteSource) (map[string]bool, error) {
				checks++
				if len(items) != 1 || items[0] != note {
					t.Fatalf("unexpected visibility check: %v", items)
				}
				return map[string]bool{note.ID: checks <= tc.visibleChecks}, nil
			})
			persist := func(_ context.Context, id string, receipts []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
				writes++
				if id != note.ID || len(receipts) != 1 || string(receipts[0].RawJSON) != string(raw) {
					t.Fatalf("unexpected admission arguments: %q, %v", id, receipts)
				}
				return hydration.NoteAdmission{Inserted: tc.writeErr == nil, Present: tc.writeErr == nil}, tc.writeErr
			}
			recovery := &noteRecovery{ctx: t.Context(), reader: retryNoteReader{noteVisibilityCheck: reader},
				write: persist, evidence: newNoteLookupEvidence(nil)}
			found, err := recovery.admitPrimary(t.Context(), note, tc.tags, observation)
			if !errors.Is(err, tc.wantErr) || (err == nil && string(found) != string(raw)) || (err != nil && len(found) != 0) {
				t.Fatalf("lookup got %s, %v, want %v", found, err, tc.wantErr)
			}
			if writes > 1 || (writes == 1) != tc.write {
				t.Fatalf("unexpected number of admission attempts: %d", writes)
			}
			if tc.writeErr == writerBusy && checks != 2 {
				t.Fatalf("write failure must recheck visibility, got %d checks", checks)
			}
		})
	}
}

type retryNoteReader struct {
	noteVisibilityCheck
	local bool
}

func (r retryNoteReader) GetEventRawByID(context.Context, string) (json.RawMessage, error) {
	if r.local {
		return json.RawMessage("{}"), nil
	}
	return nil, readmodel.ErrNotFound
}

func TestNoteRecoveryRetriesOnlyFreshApprovedVisibleReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		note := store.GuardedNoteSource{ID: "note"}
		approved := "wss://approved.example"
		receipt := readmodel.RelayEventObservation{RelayURL: approved, RawJSON: []byte("signed"), ObservedAt: time.Now()}
		r := &noteRecovery{
			ctx: t.Context(), evidence: newNoteLookupEvidence(nil), approved: []string{approved},
			wake: make(chan struct{}, 1), pending: make(map[string]*noteRecoveryTask),
		}
		visible := true
		r.reader = retryNoteReader{noteVisibilityCheck: func(context.Context, []store.GuardedNoteSource) (map[string]bool, error) {
			return map[string]bool{note.ID: visible}, nil
		}}
		writes := 0
		r.write = func(_ context.Context, id string, receipts []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
			writes++
			if id != note.ID || len(receipts) != 1 || receipts[0].RelayURL != approved ||
				!receipts[0].ObservedAt.Equal(receipt.ObservedAt) || string(receipts[0].RawJSON) != "signed" {
				t.Fatalf("unexpected receipts for %s: %v", id, receipts)
			}
			if writes == 1 {
				return hydration.NoteAdmission{}, context.DeadlineExceeded
			}
			return hydration.NoteAdmission{Inserted: true, Present: true}, nil
		}

		unknown := receipt
		unknown.RelayURL = "wss://unapproved.example"
		stale := receipt
		stale.ObservedAt = stale.ObservedAt.Add(-10 * time.Second)
		r.enqueue(note, []readmodel.RelayEventObservation{unknown, stale, receipt})
		r.enqueue(note, []readmodel.RelayEventObservation{receipt})
		if len(r.pending) != 1 {
			t.Fatalf("duplicate queued writes: %d", len(r.pending))
		}
		run, cancel := context.WithCancel(t.Context())
		r.ctx = run
		defer cancel()
		go r.run()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if writes != 2 {
			t.Fatalf("want two bounded attempts, got %d", writes)
		}
		visible = false
		r.enqueue(note, []readmodel.RelayEventObservation{receipt})
		time.Sleep(time.Second)
		synctest.Wait()
		if writes != 2 {
			t.Fatal("retry wrote after a deletion")
		}
		r.reader = retryNoteReader{local: true}
		r.enqueue(note, []readmodel.RelayEventObservation{receipt})
		time.Sleep(time.Second)
		synctest.Wait()
		if writes != 2 {
			t.Fatal("retry wrote a note that was already present locally")
		}
	})
}

func TestNoteRecoverySchedulesReadyWorkAndUsesOnlyGenuineNewerReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		r := &noteRecovery{
			ctx: t.Context(), evidence: newNoteLookupEvidence(nil),
			wake: make(chan struct{}, 1), pending: make(map[string]*noteRecoveryTask),
		}
		a := store.GuardedNoteSource{ID: "a"}
		b := store.GuardedNoteSource{ID: "b"}
		old := readmodel.RelayEventObservation{RelayURL: "wss://public.example", ObservedAt: now.Add(-8 * time.Second)}
		r.enqueue(a, []readmodel.RelayEventObservation{old})
		r.enqueue(b, []readmodel.RelayEventObservation{old})
		time.Sleep(250 * time.Millisecond)
		r.finish(a.ID, true)
		task, _ := r.next(time.Now())
		if task == nil || task.note != b {
			t.Fatal("backoff on one note blocked another ready note")
		}
		r.finish(b.ID, false)
		newer := old
		newer.ObservedAt = time.Now()
		deadline := r.pending[a.ID].stopAt
		r.enqueue(a, []readmodel.RelayEventObservation{newer})
		time.Sleep(time.Second)
		task, _ = r.next(time.Now())
		if task == nil || len(task.receipts) != 1 || !task.receipts[0].ObservedAt.Equal(newer.ObservedAt) ||
			!task.stopAt.Equal(deadline) {
			t.Fatalf("queued recovery lost the independently observed receipt or extended task lifetime: %+v", task)
		}
		time.Sleep(9 * time.Second)
		if next, _ := r.next(time.Now()); next != nil || len(r.pending) != 0 {
			t.Fatal("stale receipt remained eligible for admission")
		}
	})
}

func TestSampledNoteReadOnlyChecksEligibilityAfterConfirmedInsertion(t *testing.T) {
	evidence := newNoteLookupEvidence(nil)
	note := store.GuardedNoteSource{}
	for i := 0; ; i++ {
		note.ID = strconv.Itoa(i)
		evidence.observe(t.Context(), note.ID, false)
		if _, ok := evidence.samples[note.ID]; ok {
			break
		}
	}
	now := time.Now()
	receipts := []readmodel.RelayEventObservation{{RelayURL: "wss://public.example", ObservedAt: now}}
	evidence.recovered(note, nil, receipts)
	evidence.record(note.ID, noteAlreadyLocal)
	checks := 0
	evidence.reader = noteVisibilityCheck(func(_ context.Context, notes []store.GuardedNoteSource) (map[string]bool, error) {
		checks++
		if len(notes) != 1 || notes[0] != note {
			t.Fatalf("eligibility checked a different note: %+v", notes)
		}
		return map[string]bool{note.ID: true}, nil
	})
	evidence.observe(t.Context(), note.ID, false)
	if checks != 0 {
		t.Fatal("presence from another writer counted as a confirmed sampled insertion")
	}
	evidence.admitted(note.ID)
	evidence.admitted(note.ID)
	evidence.observe(t.Context(), note.ID, true)
	if checks != 1 {
		t.Fatalf("confirmed insertion should check one subsequent read, got %d checks", checks)
	}
}

func TestAmbiguousNoteAdmissionReconcilesPresenceWithoutInsertionCredit(t *testing.T) {
	note := store.GuardedNoteSource{ID: "note"}
	ambiguous := errors.New("transport response lost around commit")
	for _, tc := range []struct {
		name    string
		local   bool
		visible bool
		present bool
		err     error
	}{
		{name: "indexed local read confirms presence", local: true, visible: true, present: true},
		{name: "concurrent deletion withholds local presence", local: true, err: readmodel.ErrEventWithheld},
		{name: "uncommitted write stays unconfirmed", visible: true, err: ambiguous},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := retryNoteReader{local: tc.local, noteVisibilityCheck: func(context.Context, []store.GuardedNoteSource) (map[string]bool, error) {
				return map[string]bool{note.ID: tc.visible}, nil
			}}
			recovery := &noteRecovery{reader: reader}
			ctx := readmodel.WithAdmissionWorkload(t.Context(), readmodel.AdmissionPrimaryNote)
			outcome, err := recovery.reconcile(ctx, note, ambiguous)
			if !errors.Is(err, tc.err) || outcome.Present != tc.present || outcome.Inserted {
				t.Fatalf("reconciled admission = %+v, %v", outcome, err)
			}
		})
	}
}

func TestNoteRecoveryShutdownCancelsTheActiveAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		note := store.GuardedNoteSource{ID: "note"}
		reader := retryNoteReader{noteVisibilityCheck: func(context.Context, []store.GuardedNoteSource) (map[string]bool, error) {
			return map[string]bool{note.ID: true}, nil
		}}
		recovery := &noteRecovery{ctx: ctx, reader: reader, evidence: newNoteLookupEvidence(nil),
			wake: make(chan struct{}, 1), pending: make(map[string]*noteRecoveryTask)}
		started, stopped := make(chan struct{}), make(chan struct{})
		recovery.write = func(writeCtx context.Context, _ string, _ []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
			close(started)
			<-writeCtx.Done()
			return hydration.NoteAdmission{}, writeCtx.Err()
		}
		recovery.enqueue(note, []readmodel.RelayEventObservation{{ObservedAt: time.Now(), RelayURL: "wss://public.example"}})
		go func() {
			defer close(stopped)
			recovery.run()
		}()
		<-started
		cancel()
		<-stopped
	})
}
