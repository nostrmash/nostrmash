package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestContinuousRelayEnvelopeIncludesConfiguredFloor(t *testing.T) {
	dir := t.TempDir()
	cfg := config.IngestorConfig{
		Runtime: config.IngestorRuntimeConfig{
			Mode: "live", ContinuousAdmission: filepath.Join(dir, "admission.json"),
			ContinuousRate: 10, ContinuousWrites: 1, DynamicRelaySlots: 13,
			DatasetEpoch: "new", AdmissionMount: dir, AdmissionMountID: "8:1", AdmissionPGSystemID: "42",
		},
		TrustGate:     config.IngestorTrustGateConfig{Mode: "trusted_only"},
		Relay:         config.RelayConfig{RequireTLS: true},
		RelayRegistry: config.RelayRegistryConfig{Enabled: true},
	}
	for i := range 7 {
		url := fmt.Sprintf("wss://seed-%d.example", i)
		cfg.Relay.URLs = append(cfg.Relay.URLs, url)
		cfg.Relay.Allowlist = append(cfg.Relay.Allowlist, url)
	}
	_, closeGuard, err := openContinuousAdmission(cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeGuard()
	cfg.Runtime.DynamicRelaySlots = 14
	_, closeGuard, err = openContinuousAdmission(cfg)
	if err == nil {
		closeGuard()
		t.Fatal("configured sources plus live dynamic slots exceeded the 20-relay ceiling")
	}
	cfg.Relay.URLs = cfg.Relay.URLs[:4]
	cfg.Runtime.DynamicRelaySlots = 16
	_, closeGuard, err = openContinuousAdmission(cfg)
	if err == nil {
		closeGuard()
		t.Fatal("dynamic slots exceeded the independent 15-relay ceiling")
	}
}

func writeContinuousLease(t *testing.T, path string, lease continuousLease) {
	t.Helper()
	data, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestContinuousLeaseFailsClosed(t *testing.T) {
	now := time.Now()
	yes, no := true, false
	path := filepath.Join(t.TempDir(), "admission.json")
	guard := continuousAdmission{
		config:    config.IngestorRuntimeConfig{ContinuousAdmission: path, DatasetEpoch: "fresh", AdmissionMountID: "8:1", AdmissionPGSystemID: "42"},
		available: func() (uint64, error) { return continuousMinimumFree, nil },
	}
	if err := guard.check(now); !errors.Is(err, errContinuousHold) {
		t.Fatalf("missing lease sent %v", err)
	}
	for _, tc := range []struct {
		name  string
		lease continuousLease
		allow bool
	}{
		{"fresh", continuousLease{"fresh", "8:1", "42", now, &yes}, true},
		{"wrong epoch", continuousLease{"old", "8:1", "42", now, &yes}, false},
		{"wrong mount", continuousLease{"fresh", "8:2", "42", now, &yes}, false},
		{"wrong cluster", continuousLease{"fresh", "8:1", "1", now, &yes}, false},
		{"expired", continuousLease{"fresh", "8:1", "42", now.Add(-continuousObservationLifetime), &yes}, false},
		{"future", continuousLease{"fresh", "8:1", "42", now.Add(time.Second), &yes}, false},
		{"denied", continuousLease{"fresh", "8:1", "42", now, &no}, false},
		{"unknown", continuousLease{"fresh", "8:1", "42", now, nil}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeContinuousLease(t, path, tc.lease)
			if err := guard.check(now); (err == nil) != tc.allow {
				t.Fatalf("allow = %v, got %v", tc.allow, err)
			}
		})
	}
	writeContinuousLease(t, path, continuousLease{"fresh", "8:1", "42", now, &yes})
	guard.available = func() (uint64, error) { return continuousMinimumFree - 1, nil }
	if err := guard.check(now); !errors.Is(err, errContinuousHold) {
		t.Fatalf("low filesystem headroom admitted: %v", err)
	}
}

func TestContinuousAdmissionDrainsOnChangedLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	yes, no := true, false
	path := filepath.Join(t.TempDir(), "admission.json")
	attempts := make(chan time.Time, 2)
	guard := continuousAdmission{
		config:    config.IngestorRuntimeConfig{ContinuousAdmission: path, DatasetEpoch: "fresh", AdmissionMountID: "8:1", AdmissionPGSystemID: "42"},
		available: func() (uint64, error) { return continuousMinimumFree, nil },
		attempts:  attempts, slot: make(chan struct{}, 1),
	}
	lease := continuousLease{"fresh", "8:1", "42", time.Now(), &yes}
	writeContinuousLease(t, path, lease)
	entered, release := make(chan struct{}), make(chan struct{})
	first := guard.wrap(func(context.Context, string, []byte) error {
		close(entered)
		<-release
		return nil
	})
	second := guard.wrapLane(func(context.Context, string, []byte) error {
		return nil
	}, func(string) string { return "hydration" })
	firstResult, secondResult := make(chan error, 1), make(chan error, 1)
	attempts <- time.Now()
	go func() { firstResult <- first(ctx, "relay-one", nil) }()
	<-entered
	go func() { secondResult <- second(ctx, "relay-two", nil) }()
	lease.Allow = &no
	writeContinuousLease(t, path, lease)
	attempts <- time.Now()
	close(release)
	if err := <-firstResult; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-secondResult:
		t.Fatalf("held intake completed early: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	lease.Allow = &yes
	lease.ObservedAt = time.Now()
	writeContinuousLease(t, path, lease)
	attempts <- time.Now()
	if err := <-secondResult; err != nil {
		t.Fatalf("intake did not resume: %v", err)
	}
}

func TestDeferredAdmissionYieldsToPrimaryProfileAndLiveFrames(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	yes := true
	path := filepath.Join(t.TempDir(), "admission.json")
	attempts := make(chan time.Time, 1)
	guard := continuousAdmission{
		config:    config.IngestorRuntimeConfig{ContinuousAdmission: path, DatasetEpoch: "fresh", AdmissionMountID: "8:1", AdmissionPGSystemID: "42"},
		available: func() (uint64, error) { return continuousMinimumFree, nil },
		attempts:  attempts, slot: make(chan struct{}, 1),
	}
	writeContinuousLease(t, path, continuousLease{"fresh", "8:1", "42", time.Now(), &yes})
	for _, workload := range []readmodel.AdmissionWorkload{readmodel.AdmissionPrimaryProfile, ""} {
		started, release := make(chan struct{}), make(chan struct{})
		primary := guard.wrapLane(func(context.Context, string, []byte) error {
			close(started)
			<-release
			return nil
		}, func(string) string { return "test" })
		attempts <- time.Now()
		done := make(chan error, 1)
		go func() { done <- primary(readmodel.WithAdmissionWorkload(ctx, workload), "relay", nil) }()
		<-started
		attempts <- time.Now()
		deferred := guard.wrapLane(func(context.Context, string, []byte) error {
			return errors.New("deferred acquired capacity")
		}, func(string) string { return "hydration" })
		err := deferred(readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionDeferredNote), "relay", nil)
		close(release)
		if primaryErr := <-done; primaryErr != nil {
			t.Fatal(primaryErr)
		}
		if !errors.Is(err, readmodel.ErrDeferredAdmissionPressure) || len(attempts) != 1 {
			t.Fatalf("deferred work took primary or live capacity: %v, tokens=%d", err, len(attempts))
		}
		<-attempts
	}
	deferred := guard.wrapLane(func(context.Context, string, []byte) error { return nil }, func(string) string { return "hydration" })
	deferredCtx := readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionDeferredNote)
	if err := deferred(deferredCtx, "relay", nil); !errors.Is(err, readmodel.ErrDeferredAdmissionPressure) {
		t.Fatalf("deferred waited for a token: %v", err)
	}
	attempts <- time.Now()
	if err := deferred(deferredCtx, "relay", nil); err != nil {
		t.Fatalf("deferred did not use an idle writer: %v", err)
	}
}
