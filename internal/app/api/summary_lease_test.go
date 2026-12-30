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

func TestSummaryHeldLeaseRechecksAuthority(t *testing.T) {
	for _, tc := range []struct {
		name            string
		err             error
		expire, deleted bool
		want            error
	}{
		{name: "still visible"},
		{name: "expired while held", expire: true, want: readmodel.ErrEventWithheld},
		{name: "deleted while held", deleted: true, want: readmodel.ErrEventWithheld},
		{name: "unknown visibility", err: context.DeadlineExceeded, want: context.DeadlineExceeded},
		{name: "caller gone", err: context.Canceled, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				note := store.GuardedNoteSource{ID: "note", CreatedAt: start.Unix() - 10}
				raw := json.RawMessage(`{"id":"note","kind":1}`)
				receipt := readmodel.RelayEventObservation{RawJSON: raw, ObservedAt: start}
				seen := readmodel.ObservedEvent{RawJSON: raw, RelayObservations: []readmodel.RelayEventObservation{receipt}}
				var tags [][]string
				if tc.expire {
					tags = [][]string{{"expiration", strconv.FormatInt(start.Unix()+1, 10)}}
				}
				calls, checks := 0, 0
				reader := noteVisibilityCheck(func(ctx context.Context, items []store.GuardedNoteSource) (map[string]bool, error) {
					checks++
					if ctx.Err() != nil || len(items) != 1 || items[0] != note {
						t.Fatal("missing caller or visibility input")
					}
					if checks == 2 && tc.err != nil {
						return nil, tc.err
					}
					return map[string]bool{note.ID: checks == 1 || !tc.deleted}, nil
				})
				recovery := &noteRecovery{ctx: t.Context(), reader: retryNoteReader{noteVisibilityCheck: reader},
					write: func(ctx context.Context, id string, observations []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
						calls++
						if id != note.ID || len(observations) != 1 || readmodel.AdmissionWorkloadFrom(ctx) != readmodel.AdmissionPrimaryNote {
							t.Fatal("changed write")
						}
						time.Sleep(time.Second)
						return hydration.NoteAdmission{}, hydration.ErrSummaryLeaseHeld
					}, evidence: newNoteLookupEvidence(nil), tasks: make(chan noteRecoveryTask, 1), pending: make(map[string]struct{})}
				ctx, cancel := context.WithTimeout(readmodel.WithFallbackSurface(t.Context(), readmodel.FallbackNoteSummary), 2*time.Second)
				defer cancel()
				got, err := recovery.admitPrimary(ctx, note, tags, seen)
				if !errors.Is(err, tc.want) || (err != nil && len(got) != 0) || (err == nil && string(got) != string(raw)) {
					t.Fatalf("body %q error %v", got, err)
				}
				if calls != 1 || checks != 2 || len(recovery.tasks) != 1 {
					t.Fatalf("writes %d, visibility %d, deferred %d", calls, checks, len(recovery.tasks))
				}
				queued := <-recovery.tasks
				if queued.pressureOnly || len(queued.receipts) != 1 || !queued.receipts[0].ObservedAt.Equal(start) {
					t.Fatal("changed proof or pressure sample")
				}
			})
		})
	}
}
