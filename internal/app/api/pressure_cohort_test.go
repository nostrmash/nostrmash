package appapi

import (
	"context"
	"fmt"
	"hash/maphash"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestDisjointPressureReturns(t *testing.T) {
	original, _, ack := testReturns(t, 1)
	original.sampleEvery = 2
	c, err := newPressureCohort(original)
	if err != nil {
		t.Fatal(err)
	}
	if c.limit != 4096 || c.sampleEvery != 16 || c.sampleOffset != 1 {
		t.Fatal("wrong bound")
	}
	now := time.Now()
	c.now = func() time.Time { return now }
	counts := map[string]int{}
	c.record = func(lane, result, age string, size int) {
		if lane != "note_pressure" {
			t.Fatal(lane)
		}
		counts[result]++
	}
	proof := strings.Repeat("a", 64)
	var selected string
	for i := range 2048 {
		id := fmt.Sprintf("%064x", i)
		if maphash.String(original.seed, id)%2 == 0 {
			original.enroll(id, "primary_note", proof, 0, 0, 1)
		}
		c.enroll(id, "note_pressure", proof, 0, 0, 1)
		if c.entries[maphash.String(c.seed, id)] != nil {
			if maphash.String(original.seed, id)%16 != 1 {
				t.Fatal("overlap")
			}
			selected = id
		}
	}
	if selected == "" || counts["enrolled"] == 0 || ack["enrolled"] == 0 {
		t.Fatal("no sample")
	}
	c.observeReturn(selected, now, nil)
	now = now.Add(time.Minute)
	c.observeReturn(selected, now, readmodel.ErrNotFound)
	c.observeReturn(selected, now, nil)
	if counts["observed_local_miss"] != 1 || counts["observed_local_hit"] != 0 {
		t.Fatal(counts)
	}
	now = now.Add(returnWindow)
	c.expire(now)
	if counts["no_return"]+1 != counts["enrolled"] {
		t.Fatal(counts)
	}
}

// Obtain the real client-side classification without making network calls
// inside the virtual-clock retry test.
func pressureResponse(t *testing.T) error {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "note-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "admission")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTooManyRequests) })}
	go func() { _ = srv.Serve(listener) }()
	defer srv.Close()
	client, err := hydration.NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.AdmitFallbackNote(t.Context(), "note", []readmodel.RelayEventObservation{{RawJSON: []byte("{}")}})
	if reason, _ := hydration.LookupAdmissionFailure(err); reason != "rate_limited" {
		t.Fatal(err)
	}
	return err
}

func TestPressureAfterExhaustion(t *testing.T) {
	rejected := pressureResponse(t)
	for _, tc := range []string{"pressure", "unknown_primary", "unknown_first_retry", "unknown_last_retry", "confirmed", "hidden"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				note := store.GuardedNoteSource{ID: strings.Repeat("1", 64), Pubkey: strings.Repeat("2", 64)}
				e := newNoteLookupEvidence(nil)
				c, _, counts := testReturns(t, 1)
				e.pressure = c
				reader := retryNoteReader{noteVisibilityCheck: func(context.Context, []store.GuardedNoteSource) (map[string]bool, error) {
					return map[string]bool{note.ID: tc != "hidden"}, nil
				}}
				calls := 0
				r := noteRecovery{ctx: t.Context(), evidence: e, reader: reader}
				r.write = func(context.Context, string, []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
					calls++
					if tc == "unknown_first_retry" && calls == 1 || tc == "unknown_last_retry" && calls == 2 {
						return hydration.NoteAdmission{}, context.DeadlineExceeded
					}
					return hydration.NoteAdmission{Present: tc == "confirmed"}, rejected
				}
				r.retry(noteRecoveryTask{note: note, pressureOnly: tc != "unknown_primary", receipts: []readmodel.RelayEventObservation{{ObservedAt: time.Now(), RawJSON: []byte("{}")}}})
				if (counts["enrolled"] == 1) != (tc == "pressure") {
					t.Fatal(counts)
				}
				if tc == "pressure" && calls != 2 {
					t.Fatal(calls)
				}
				if tc == "hidden" && calls != 0 {
					t.Fatal(calls)
				}
			})
		})
	}
}

func BenchmarkUntrackedPressureReturn(b *testing.B) {
	c, err := newReturnCohort(4096, 16)
	if err != nil {
		b.Fatal(err)
	}
	c.sampleOffset = 1
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("%064x", i)
	}
	start := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.observeReturn(keys[i%len(keys)], start, readmodel.ErrNotFound)
	}
}
