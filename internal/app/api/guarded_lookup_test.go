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
		writeResult   hydration.NoteAdmission
		writeErr      error
		queued        bool
		alreadyLocal  bool
		wantErr       error
	}{
		{name: "public note", visibleChecks: 1, write: true},
		{name: "protected note", tags: [][]string{{"-"}}, visibleChecks: 1},
		{name: "expired note", tags: [][]string{{"expiration", "1"}}, wantErr: readmodel.ErrEventWithheld},
		{name: "no attributable receipt", noReceipt: true, visibleChecks: 1},
		{name: "deletion evidence on first read", wantErr: readmodel.ErrEventWithheld},
		{name: "writer rejects visibility", visibleChecks: 1, write: true,
			writeErr: readmodel.ErrEventWithheld, wantErr: readmodel.ErrEventWithheld},
		{name: "writer allows read-through", visibleChecks: 1, write: true, writeErr: readmodel.ErrLookupReadThrough},
		{name: "busy writer and visible note", visibleChecks: 2, write: true, writeErr: writerBusy},
		{name: "timeout before an acknowledgement", visibleChecks: 2, write: true,
			writeErr: context.DeadlineExceeded, queued: true},
		{name: "lost acknowledgement with a locally visible event", visibleChecks: 2, write: true,
			writeErr: context.DeadlineExceeded, alreadyLocal: true},
		{name: "lost acknowledgement with local presence and a new deletion", visibleChecks: 1, write: true,
			writeErr: context.DeadlineExceeded, alreadyLocal: true, wantErr: readmodel.ErrEventWithheld},
		{name: "timeout after an acknowledged insertion", visibleChecks: 2, write: true,
			writeResult: hydration.NoteAdmission{Present: true, Inserted: true}, writeErr: context.DeadlineExceeded},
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
				return tc.writeResult, tc.writeErr
			}
			recovery := &noteRecovery{ctx: t.Context(), reader: retryNoteReader{noteVisibilityCheck: reader, local: tc.alreadyLocal},
				write: persist, evidence: newNoteLookupEvidence(nil), tasks: make(chan noteRecoveryTask, 1),
				pending: make(map[string]struct{})}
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
			if queued := len(recovery.tasks) != 0; queued != tc.queued {
				t.Fatalf("retry queue outcome %t, want %t", queued, tc.queued)
			}
		})
	}
}

func TestSharedPrimaryWriteSurvivesOwnerDeadlineAndRechecksFollowerVisibility(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		note := store.GuardedNoteSource{ID: "shared-note"}
		raw := json.RawMessage(`{"id":"shared-note","kind":1}`)
		observation := readmodel.ObservedEvent{RawJSON: raw, RelayObservations: []readmodel.RelayEventObservation{
			{RelayURL: "wss://source.example", RawJSON: raw, ObservedAt: time.Now()},
		}}
		visible := true
		started := make(chan struct{})
		complete := make(chan struct{})
		writes := 0
		r := &noteRecovery{ctx: t.Context(), evidence: newNoteLookupEvidence(nil),
			reader: retryNoteReader{noteVisibilityCheck: func(_ context.Context, _ []store.GuardedNoteSource) (map[string]bool, error) {
				return map[string]bool{note.ID: visible}, nil
			}},
			write: func(ctx context.Context, _ string, _ []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
				writes++
				close(started)
				select {
				case <-ctx.Done():
					return hydration.NoteAdmission{}, ctx.Err()
				case <-complete:
					return hydration.NoteAdmission{Present: true, Inserted: true}, nil
				}
			}}
		owner, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		ownerErr, followerErr := make(chan error, 1), make(chan error, 1)
		go func() { _, err := r.admitPrimary(owner, note, nil, observation); ownerErr <- err }()
		<-started
		go func() { _, err := r.admitPrimary(t.Context(), note, nil, observation); followerErr <- err }()
		synctest.Wait()
		r.mu.Lock()
		waiters := r.primary.waiters
		r.mu.Unlock()
		if waiters != 2 {
			t.Fatalf("expected two independent callers, got %d", waiters)
		}
		if err := <-ownerErr; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("owner did not time out independently: %v", err)
		}
		visible = false
		close(complete)
		if err := <-followerErr; !errors.Is(err, readmodel.ErrEventWithheld) {
			t.Fatalf("follower ignored a deletion after the shared write began: %v", err)
		}
		if writes != 1 {
			t.Fatalf("expected one writer attempt, got %d", writes)
		}
	})
}

func TestPrimaryAdmissionCancelsAbandonedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		note := store.GuardedNoteSource{ID: "abandoned"}
		event := []readmodel.RelayEventObservation{{ObservedAt: time.Now()}}
		canceled := make(chan error, 1)
		r := &noteRecovery{ctx: t.Context(), evidence: newNoteLookupEvidence(nil),
			write: func(work context.Context, _ string, _ []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
				<-work.Done()
				canceled <- work.Err()
				return hydration.NoteAdmission{}, work.Err()
			}}
		caller, cancel := context.WithCancel(t.Context())
		returned := make(chan error, 1)
		go func() {
			_, _, err := r.persistPrimary(caller, note, event)
			returned <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-returned; !errors.Is(err, context.Canceled) {
			t.Fatalf("abandoned caller returned %v", err)
		}
		if err := <-canceled; !errors.Is(err, context.Canceled) {
			t.Fatalf("last caller did not cancel guarded work: %v", err)
		}
		synctest.Wait()
		if r.primary != nil {
			t.Fatal("canceled operation remained registered")
		}
	})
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
			tasks: make(chan noteRecoveryTask, noteRecoveryQueueLimit), pending: make(map[string]struct{}),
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
			return hydration.NoteAdmission{Present: true, Inserted: true}, nil
		}

		unknown := receipt
		unknown.RelayURL = "wss://unapproved.example"
		stale := receipt
		stale.ObservedAt = stale.ObservedAt.Add(-10 * time.Second)
		r.enqueue(note, []readmodel.RelayEventObservation{unknown, stale, receipt})
		r.enqueue(note, []readmodel.RelayEventObservation{receipt})
		if len(r.tasks) != 1 {
			t.Fatalf("duplicate queued writes: %d", len(r.tasks))
		}
		r.retry(<-r.tasks)
		if writes != 2 {
			t.Fatalf("want two bounded attempts, got %d", writes)
		}
		visible = false
		r.retry(noteRecoveryTask{note: note, receipts: []readmodel.RelayEventObservation{receipt}})
		if writes != 2 {
			t.Fatal("retry wrote after a deletion")
		}
		r.reader = retryNoteReader{local: true}
		r.retry(noteRecoveryTask{note: note, receipts: []readmodel.RelayEventObservation{receipt}})
		if writes != 2 {
			t.Fatal("retry wrote a note that was already present locally")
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
