package runtime

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestGuardedSignedProfileReachesCanonicalDerivation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "guarded signed profile"), "guarded_profile")
	if err := store.Migrate(ctx, pool, "guarded-profile-rehearsal"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	cfg := config.IngestorConfig{
		Runtime: config.IngestorRuntimeConfig{Mode: "live"},
		Relay: config.RelayConfig{ActiveFilterGroup: "default_v1",
			FilterGroups: map[string]config.FilterGroup{"default_v1": {Kinds: []int{0}}}},
		TrustGate: config.IngestorTrustGateConfig{Mode: "trusted_only"},
	}
	r, err := buildRunner(slog.Default(), cfg, pool)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("/tmp", "nmp-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	hold, allow := false, true
	cfg.Runtime.ContinuousAdmission = filepath.Join(dir, "lease.json")
	cfg.Runtime.DatasetEpoch, cfg.Runtime.AdmissionMountID, cfg.Runtime.AdmissionPGSystemID = "fresh", "8:1", "42"
	attempts := make(chan time.Time, 3)
	r.admission = &continuousAdmission{config: cfg.Runtime, attempts: attempts,
		slot: make(chan struct{}, 1), available: func() (uint64, error) { return continuousMinimumFree, nil }}
	lease := continuousLease{"fresh", "8:1", "42", time.Now(), &hold}
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	path := filepath.Join(dir, "p.sock")
	listener, release, err := hydration.ListenForProfileAdmission(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	stopped := make(chan error, 1)
	defer func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	}()
	go func() { stopped <- hydration.ServeProfileAdmission(ctx, listener, r.admitProfileObservation) }()
	client, err := hydration.NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}

	seen := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	pubkey, id, raw := rehearsalSignedEvent(t, 11, seen.Unix(), 0, `{"name":"guarded profile fixture"}`)
	profile := readmodel.Profile{Pubkey: pubkey, MetadataEventID: id, MetadataCreatedAt: seen.Unix(),
		RelayObservations: []readmodel.RelayEventObservation{
			{RawJSON: raw, RelayURL: "wss://two.example", ObservedAt: seen.Add(time.Second)},
			{RawJSON: raw, RelayURL: "wss://one.example", ObservedAt: seen},
		}}
	short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	err = r.admitProfileObservation(short, hydration.ProfileObservation{
		Pubkey: pubkey, EventID: id, CreatedAt: seen.Unix(), Receipt: profile.RelayObservations[1],
	})
	stop()
	if err == nil {
		t.Fatal("a held resource lease allowed a profile write")
	}
	if _, err := r.eventStore.GetEventRawByID(ctx, id); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("held lookup changed canonical state: %v", err)
	}

	lease.Allow, lease.ObservedAt = &allow, time.Now()
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	for range 3 {
		attempts <- time.Now()
	}
	if err := client.PersistFallbackProfile(ctx, profile); err != nil {
		t.Fatal(err)
	}
	duplicate := profile
	duplicate.RelayObservations = profile.RelayObservations[:1]
	if err := client.PersistFallbackProfile(ctx, duplicate); err != nil {
		t.Fatal(err)
	}
	event, err := r.eventStore.GetEventRawByID(ctx, id)
	if err != nil || !nostr.ParseAndValidate(event, nostr.Options{}).Valid() {
		t.Fatalf("canonical signed profile missing or invalid: %v", err)
	}
	var same, projected bool
	var observed time.Time
	var jobs, checkpoints int
	if err := pool.QueryRow(ctx, `
		SELECT $1::jsonb=$2::jsonb,
			EXISTS (SELECT 1 FROM profiles_latest WHERE pubkey=$3),
			(SELECT seen_at FROM event_relays WHERE event_id=$4 AND is_first_seen),
			(SELECT count(*) FROM jobs WHERE idempotency_key LIKE '%:'||$4),
			(SELECT count(*) FROM ingest_checkpoints)
	`, event, raw, pubkey, id).Scan(&same, &projected, &observed, &jobs, &checkpoints); err != nil {
		t.Fatal(err)
	}
	if !same || projected || !observed.Equal(seen) || jobs != 1 || checkpoints != 0 {
		t.Fatalf("canonical parity=%t projected=%t first=%s jobs=%d checkpoints=%d", same, projected, observed, jobs, checkpoints)
	}
	if err := derivation.NewHandlers(pool).DeriveEventBundle(ctx, id); err != nil {
		t.Fatal(err)
	}
	var winner string
	if err := pool.QueryRow(ctx, "SELECT metadata_event_id FROM profiles_latest WHERE pubkey=$1", pubkey).Scan(&winner); err != nil || winner != id {
		t.Fatalf("derivation projected %q for %q: %v", winner, id, err)
	}
}
