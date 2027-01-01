package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestHeldLeaseSummaryOverPrivateSocket(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "a")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	client, err := hydration.NewProfileAdmissionClient(socket)
	if err != nil {
		t.Fatal(err)
	}
	guard := continuousAdmission{
		config:    config.IngestorRuntimeConfig{ContinuousAdmission: filepath.Join(dir, "lease"), DatasetEpoch: "fresh", AdmissionMountID: "8:1", AdmissionPGSystemID: "42"},
		available: func() (uint64, error) { return continuousMinimumFree, nil },
		slot:      make(chan struct{}, 1),
	}
	no := false
	writeContinuousLease(t, guard.config.ContinuousAdmission, continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: time.Now(), Allow: &no})
	guard.baseline = []string{"wss://one.example"}
	r := runner{kinds: []int{1}, admission: &guard}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- hydration.ServeLookupAdmission(ctx, l, time.Second, nil, r.admitEventObservation, true)
	}()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	read, cancel := context.WithTimeout(readmodel.WithFallbackSurface(ctx, readmodel.FallbackNoteSummary), 2*time.Second)
	defer cancel()
	start := time.Now()
	ack, err := client.AdmitFallbackNote(readmodel.WithAdmissionWorkload(read, readmodel.AdmissionPrimaryNote), "test", []readmodel.RelayEventObservation{{RawJSON: json.RawMessage("{}"), ObservedAt: start, RelayURL: guard.baseline[0]}})
	reason, retryable := hydration.LookupAdmissionFailure(err)
	t.Logf("outcome %s elapsed %s, caller %v", reason, time.Since(start), read.Err())
	if ack.Present || ack.Inserted || reason != "lease_held" || !retryable || read.Err() != nil || time.Since(start) < time.Second || len(guard.slot) != 0 {
		t.Fatalf("unavailable recheck after held lease, deadline %v, result %v", errors.Is(err, context.DeadlineExceeded), ack)
	}
}

func TestSummaryLeaseStillChecksPermission(t *testing.T) {
	for _, tc := range []struct {
		name       string
		workload   readmodel.AdmissionWorkload
		surface    readmodel.FallbackSurface
		openAtPoll bool
		want       error
	}{
		{"resume", readmodel.AdmissionPrimaryNote, readmodel.FallbackNoteSummary, true, nil},
		{"denied", readmodel.AdmissionPrimaryNote, readmodel.FallbackNoteSummary, false, hydration.ErrSummaryLeaseHeld},
		{"exact", readmodel.AdmissionPrimaryNote, readmodel.FallbackEventByID, false, context.DeadlineExceeded},
		{"deferred", readmodel.AdmissionDeferredNote, readmodel.FallbackNoteSummary, false, context.DeadlineExceeded},
		{"profile", readmodel.AdmissionPrimaryProfile, readmodel.FallbackNoteSummary, false, context.DeadlineExceeded},
		{"live", "", "", false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				path := filepath.Join(dir, "lease")
				yes := true
				writeContinuousLease(t, path, continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: time.Now(), Allow: &yes})
				checks := 0

				g := continuousAdmission{
					config: config.IngestorRuntimeConfig{ContinuousAdmission: path, DatasetEpoch: "fresh", AdmissionMountID: "8:1", AdmissionPGSystemID: "42"},
					available: func() (uint64, error) {
						checks++
						if checks > 1 && tc.openAtPoll {
							return continuousMinimumFree, nil
						}
						return continuousMinimumFree - 1, nil
					},
					slot: make(chan struct{}, 1),
				}
				ticker := time.NewTicker(100 * time.Millisecond)
				defer ticker.Stop()
				grants := make(chan struct{})
				g.grants = grants
				pace, stop := context.WithCancel(t.Context())
				defer stop()
				go g.dispatch(pace, ticker.C, grants)
				calls := 0
				work := g.wrapLane(func(context.Context, string, []byte) error { calls++; return nil }, func(string) string { return "hydration" })
				ctx, cancel := context.WithTimeout(readmodel.WithAdmissionWorkload(readmodel.WithFallbackSurface(t.Context(), tc.surface), tc.workload), 1500*time.Millisecond)
				defer cancel()
				err := work(ctx, "relay", nil)
				if !errors.Is(err, tc.want) || len(g.slot) != 0 {
					t.Fatalf("error %v, occupied %d", err, len(g.slot))
				}
				if tc.openAtPoll {
					if calls != 1 || checks != 3 {
						t.Fatalf("writes=%d checks=%d", calls, checks)
					}
				} else if calls != 0 || checks != 2 {
					t.Fatalf("writes=%d checks=%d", calls, checks)
				}
			})
		})
	}
}
