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

func TestContinuousCrawlerRequiresSharedAuthorityAndRoute(t *testing.T) {
	dir := t.TempDir()
	const live = "wss://ingestion.example"
	const shared = "wss://crawler.example"
	cfg := config.IngestorConfig{
		Shared: config.SharedConfig{LifecyclePin: "pinned"},
		Runtime: config.IngestorRuntimeConfig{
			Mode: "live", ContinuousAdmission: filepath.Join(dir, "admission.json"),
			ContinuousRate: 10, ContinuousWrites: 1,
			DatasetEpoch: "new", AdmissionMount: dir, AdmissionMountID: "8:1", AdmissionPGSystemID: "42",
		},
		TrustGate: config.IngestorTrustGateConfig{Mode: "trusted_only"},
		Relay:     config.RelayConfig{RequireTLS: true, URLs: []string{live, shared}, Allowlist: []string{live, shared}},
		ContactCrawl: config.IngestorContactCrawlConfig{
			Enabled: true, BatchSize: 1, MaxRelaysPerPubkey: 3, MaxPending: 100,
			RelayAllowlist: []string{shared}, PressureFile: filepath.Join(dir, "graph.json"),
		},
	}
	check := func(cfg config.IngestorConfig, admitted bool) {
		t.Helper()
		_, stop, err := openContinuousAdmission(cfg)
		if stop != nil {
			stop()
		}
		if (err == nil) != admitted {
			t.Fatalf("admitted=%v, got %v", admitted, err)
		}
	}
	check(cfg, true)
	legacyBatch := cfg
	legacyBatch.ContactCrawl.BatchSize = 20
	check(legacyBatch, false)
	disabled := cfg
	disabled.Relay.Disabled = []string{shared}
	check(disabled, false)
	disjoint := cfg
	disjoint.ContactCrawl.RelayAllowlist = []string{"wss://outside.example"}
	check(disjoint, false)
	noLiveFallback := cfg
	noLiveFallback.Relay.URLs = []string{live}
	check(noLiveFallback, false)
	differentMount := cfg
	differentMount.ContactCrawl.PressureFile = filepath.Join(t.TempDir(), "graph.json")
	check(differentMount, false)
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
		{"fresh", continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now, Allow: &yes}, true},
		{"wrong epoch", continuousLease{Epoch: "old", MountID: "8:1", PGSystemID: "42", ObservedAt: now, Allow: &yes}, false},
		{"wrong mount", continuousLease{Epoch: "fresh", MountID: "8:2", PGSystemID: "42", ObservedAt: now, Allow: &yes}, false},
		{"wrong cluster", continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "1", ObservedAt: now, Allow: &yes}, false},
		{"expired", continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now.Add(-continuousObservationLifetime), Allow: &yes}, false},
		{"future", continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now.Add(time.Second), Allow: &yes}, false},
		{"denied", continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now, Allow: &no}, false},
		{"unknown", continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now, Allow: nil}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeContinuousLease(t, path, tc.lease)
			if err := guard.check(now); (err == nil) != tc.allow {
				t.Fatalf("allow = %v, got %v", tc.allow, err)
			}
		})
	}
	writeContinuousLease(t, path, continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now, Allow: &yes})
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
		slot:      make(chan struct{}, 1),
	}
	manualGrants(t, &guard, attempts)
	lease := continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: time.Now(), Allow: &yes}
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

// Existing lease/socket fixtures script grants, including grants before a
// request starts. The actual lossy ticker is exercised separately.
func manualGrants(t *testing.T, g *continuousAdmission, attempts <-chan time.Time) {
	t.Helper()
	grants := make(chan struct{})
	g.grants = grants
	go func() {
		for {
			select {
			case <-t.Context().Done():
				return
			case <-attempts:
			}
			select {
			case <-t.Context().Done():
				return
			case g.slot <- struct{}{}:
			}
			select {
			case <-t.Context().Done():
				<-g.slot
				return
			case grants <- struct{}{}:
			}
		}
	}()
}
