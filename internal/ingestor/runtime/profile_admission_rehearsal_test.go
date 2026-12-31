package runtime

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestGuardedSignedProfileReachesCanonicalDerivation(t *testing.T) {
	t.Run("restored", func(t *testing.T) { testGuardedSignedProfileReachesCanonicalDerivation(t, false) })
	t.Run("fair_dispatch", func(t *testing.T) { testGuardedSignedProfileReachesCanonicalDerivation(t, true) })
}

func testGuardedSignedProfileReachesCanonicalDerivation(t *testing.T, fair bool) {
	t.Helper()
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
			FilterGroups: map[string]config.FilterGroup{"default_v1": {Kinds: []int{0, 1}}}},
		TrustGate: config.IngestorTrustGateConfig{Mode: "trusted_only"},
	}
	r, err := buildRunner(t.Context(), slog.Default(), cfg, pool)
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
	var free atomic.Uint64
	free.Store(continuousMinimumFree)
	r.admission = &continuousAdmission{config: cfg.Runtime, attempts: attempts,
		slot: make(chan struct{}, 1), baseline: []string{"wss://one.example", "wss://two.example"}, available: func() (uint64, error) { return free.Load(), nil }}
	if fair {
		dispatch := newContinuousDispatch(r.admission)
		r.admission.dispatch = dispatch
		go dispatch.run(ctx)
		defer func() {
			cancel()
			<-dispatch.stopped
		}()
	}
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
	_, commitID, commitRaw := rehearsalSignedEvent(t, 11, time.Now().Unix(), 1, "lookup canceled after commit")
	commitObserved := make(chan error, 1)
	admitEvent := func(request context.Context, observation hydration.EventObservation) error {
		err := r.admitEventObservation(request, observation)
		if observation.EventID == commitID {
			commitObserved <- err
			// Keep the acknowledgement behind the real transaction so the
			// caller can disconnect before learning whether it committed.
			<-request.Done()
		}
		return err
	}
	go func() {
		stopped <- hydration.ServeLookupAdmission(ctx, listener, 0, r.admitProfileObservation, admitEvent, false)
	}()
	client, err := hydration.NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}

	seen := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	pubkey, id, raw := rehearsalSignedEvent(t, 11, seen.Unix(), 0, `{"name":"guarded profile fixture"}`)
	profile := readmodel.ObservedProfile{Profile: readmodel.Profile{Pubkey: pubkey, MetadataEventID: id, MetadataCreatedAt: seen.Unix()},
		RelayObservations: []readmodel.RelayEventObservation{
			{RawJSON: raw, RelayURL: "wss://two.example", ObservedAt: seen.Add(time.Second)},
			{RawJSON: raw, RelayURL: "wss://one.example", ObservedAt: seen},
		}}
	receipt := hydration.ProfileObservation{
		Pubkey: pubkey, EventID: id, CreatedAt: seen.Unix(), Receipt: profile.RelayObservations[1],
	}
	checkDenied := func(reason string) {
		t.Helper()
		short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		defer stop()
		if err := r.admitProfileObservation(short, receipt); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s allowed or returned an unexpected admission result: %v", reason, err)
		}
		if _, err := r.eventStore.GetEventRawByID(ctx, id); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("%s changed canonical state: %v", reason, err)
		}
	}
	checkDenied("held lease")
	lease.Allow, lease.ObservedAt = &allow, time.Now().Add(-time.Minute)
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	checkDenied("expired observer lease")
	if err := os.Remove(cfg.Runtime.ContinuousAdmission); err != nil {
		t.Fatal(err)
	}
	checkDenied("missing observer lease")
	lease.ObservedAt = time.Now()
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	free.Store(continuousMinimumFree - 1)
	checkDenied("exhausted disk budget")
	free.Store(continuousMinimumFree)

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
	search := &hydrationSearchRecorder{offline: true}
	worker := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{MeiliClient: search})
	if err := worker.DeriveEventBundle(ctx, id); err != nil {
		t.Fatal(err)
	}
	var winner string
	if err := pool.QueryRow(ctx, "SELECT metadata_event_id FROM profiles_latest WHERE pubkey=$1", pubkey).Scan(&winner); err != nil || winner != id {
		t.Fatalf("derivation projected %q for %q: %v", winner, id, err)
	}
	if synced, _, err := worker.DrainPendingProfileMeilisearchSyncBatch(ctx, 10); synced != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("search interruption synced=%d err=%v", synced, err)
	}
	var queued bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pending_meilisearch_syncs WHERE event_id=$1)", id).Scan(&queued); err != nil || !queued {
		t.Fatalf("search interruption lost the queue entry: queued=%t err=%v", queued, err)
	}
	if _, err := r.eventStore.GetEventRawByID(ctx, id); err != nil {
		t.Fatalf("search interruption hid the local canonical event: %v", err)
	}
	recovered := &hydrationSearchRecorder{}
	worker = derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{MeiliClient: recovered})
	if synced, picked, err := worker.DrainPendingProfileMeilisearchSyncBatch(ctx, 10); synced != 1 || picked != 1 || err != nil {
		t.Fatalf("search recovery synced=%d picked=%d err=%v", synced, picked, err)
	}
	if !slices.Equal(recovered.eventIDs, []string{id}) {
		t.Fatalf("search retried the wrong canonical event: %v", recovered.eventIDs)
	}

	noteSeen := time.Now().UTC().Truncate(time.Microsecond).Add(-2 * time.Second)
	noteAuthor, noteID, noteRaw := rehearsalSignedEvent(t, 11, noteSeen.Unix(), 1, "guarded exact note")
	noteReceipts := []readmodel.RelayEventObservation{
		{RawJSON: noteRaw, RelayURL: "wss://two.example", ObservedAt: noteSeen.Add(time.Second)},
		{RawJSON: noteRaw, RelayURL: "wss://one.example", ObservedAt: noteSeen},
	}
	if err := r.trustedSet.Refresh(ctx, &fakeTrustedLoader{pubkeys: []string{noteAuthor}}); err != nil {
		t.Fatal(err)
	}
	lease.Allow, lease.ObservedAt = &hold, time.Now()
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	err = client.PersistFallbackEventObservations(short, noteID, noteReceipts)
	stop()
	if err == nil {
		t.Fatal("event lookup reported success while the same lease held live intake")
	}
	if _, err := r.eventStore.GetEventRawByID(ctx, noteID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("held event lookup changed storage: %v", err)
	}
	lease.Allow, lease.ObservedAt = &allow, time.Now()
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	for range 3 {
		attempts <- time.Now()
	}
	if err := client.PersistFallbackEventObservations(ctx, id, noteReceipts[:1]); err == nil {
		t.Fatal("event lookup accepted a different signed event")
	}
	deferred := readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionDeferredNote)
	persisted, err := client.AdmitFallbackNote(deferred, noteID, noteReceipts)
	if err != nil || !persisted.Present || !persisted.Inserted {
		t.Fatalf("canonical note insertion not acknowledged: %+v, %v", persisted, err)
	}
	var sameNote bool
	if err := pool.QueryRow(ctx, `
		SELECT raw_json=$1::jsonb,
		       (SELECT seen_at FROM event_relays WHERE event_id=$2 AND is_first_seen),
		       (SELECT count(*) FROM jobs WHERE idempotency_key LIKE '%:'||$2),
		       (SELECT count(*) FROM ingest_checkpoints)
		FROM events WHERE id=$2
	`, noteRaw, noteID).Scan(&sameNote, &observed, &jobs, &checkpoints); err != nil {
		t.Fatal(err)
	}
	if !sameNote || !observed.Equal(noteSeen) || jobs != 1 || checkpoints != 0 {
		t.Fatalf("note parity=%t first=%s jobs=%d checkpoints=%d", sameNote, observed, jobs, checkpoints)
	}
	worker = derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{MeiliClient: &hydrationSearchRecorder{offline: true}})
	if err := worker.DeriveEventBundle(ctx, noteID); err != nil {
		t.Fatal(err)
	}
	if synced, _, err := worker.DrainPendingNoteMeilisearchSyncBatch(ctx, 10); synced != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("note search interruption synced=%d err=%v", synced, err)
	}
	recovered.eventIDs = nil
	worker = derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{MeiliClient: recovered})
	if synced, picked, err := worker.DrainPendingNoteMeilisearchSyncBatch(ctx, 10); synced != 1 || picked != 1 || err != nil ||
		!slices.Equal(recovered.eventIDs, []string{noteID}) {
		t.Fatalf("note search recovery synced=%d picked=%d ids=%v err=%v", synced, picked, recovered.eventIDs, err)
	}
	now := time.Now().UTC()
	deleter, deletedID, deletedRaw := rehearsalSignedEvent(t, 11, now.Unix(), 1, "deleted exact note")
	if _, err := pool.Exec(ctx, `
		INSERT INTO deletion_events (event_id, deleter_pubkey, target_event_id, created_at, derivation_version)
		VALUES ('fixture-tombstone', $1, $2, $3, 1)
	`, deleter, deletedID, now.Unix()); err != nil {
		t.Fatal(err)
	}
	deletedReceipt := readmodel.RelayEventObservation{RawJSON: deletedRaw, RelayURL: "wss://unconfigured.example", ObservedAt: now}
	if err := client.PersistFallbackEventObservations(ctx, deletedID, []readmodel.RelayEventObservation{deletedReceipt}); err == nil {
		t.Fatal("unconfigured relay admitted")
	}
	deletedReceipt.RelayURL = "wss://one.example"
	lease.ObservedAt = time.Now()
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	attempts <- time.Now()
	if err := client.PersistFallbackEventObservations(ctx, deletedID, []readmodel.RelayEventObservation{deletedReceipt}); !errors.Is(err, readmodel.ErrEventWithheld) {
		t.Fatalf("deleted event receipt was not withheld: %v", err)
	}
	if _, err := r.eventStore.GetEventRawByID(ctx, deletedID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deleted note became canonical: %v", err)
	}
	now = time.Now().UTC()
	_, untrustedID, untrustedRaw := rehearsalSignedEvent(t, 12, now.Unix(), 1, "trust-excluded root note")
	untrusted := readmodel.RelayEventObservation{RawJSON: untrustedRaw, RelayURL: "wss://one.example", ObservedAt: now}
	attempts <- time.Now()
	err = client.PersistFallbackEventObservations(ctx, untrustedID, []readmodel.RelayEventObservation{untrusted})
	reason, retryable := hydration.LookupAdmissionFailure(err)
	if !errors.Is(err, readmodel.ErrLookupTrustExcluded) || reason != "trust_excluded" || retryable {
		t.Fatalf("known trust exclusion was reported as transient pressure: %v", err)
	}
	if _, err := r.eventStore.GetEventRawByID(ctx, untrustedID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("untrusted root note became canonical: %v", err)
	}

	lease.ObservedAt = time.Now()
	writeContinuousLease(t, cfg.Runtime.ContinuousAdmission, lease)
	attempts <- time.Now()
	receiptAfterCommit := []readmodel.RelayEventObservation{
		{RawJSON: commitRaw, RelayURL: "wss://one.example", ObservedAt: time.Now()},
	}
	caller, disconnect := context.WithCancel(readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionPrimaryNote))
	defer disconnect()
	reply := make(chan error, 1)
	go func() {
		result, err := client.AdmitFallbackNote(caller, commitID, receiptAfterCommit)
		if result.Present || result.Inserted {
			reply <- errors.New("canceled caller received a confirmed insertion")
			return
		}
		reply <- err
	}()
	select {
	case err := <-commitObserved:
		if err != nil {
			t.Fatalf("guarded canonical write failed before the cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("guarded writer did not reach commit")
	}
	disconnect()
	select {
	case err := <-reply:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("caller did not observe delivery cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("canceled caller did not exit")
	}
	if _, err := r.eventStore.GetEventRawByID(ctx, commitID); err != nil {
		t.Fatalf("cancellation lost the committed observation: %v", err)
	}
}

type hydrationSearchRecorder struct {
	offline  bool
	eventIDs []string
}

func (s *hydrationSearchRecorder) Enabled() bool { return true }

func (s *hydrationSearchRecorder) SyncEvent(ctx context.Context, pool *pgxpool.Pool, id string) error {
	return s.SyncEventsBatch(ctx, pool, []string{id})
}

func (s *hydrationSearchRecorder) SyncEventsBatch(_ context.Context, _ *pgxpool.Pool, ids []string) error {
	if s.offline {
		return context.DeadlineExceeded
	}
	s.eventIDs = append(s.eventIDs, ids...)
	return nil
}

func TestLifecycleProfileLookupUsesGuardedSocketAndCurrentProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "lifecycle profile lookup"), "lifecycle_trial")
	if err := store.Migrate(ctx, pool, "lifecycle-guarded-profile"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":1,"generation":1,"preset":"balanced",
		"capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000},
		"acquisition":{"0":"current_state"}}`))
	if err != nil {
		t.Fatal(err)
	}
	s := store.NewPostgresStore(pool)
	trial, err := s.InstallLifecycleRehearsal(ctx, nil, policy, nil)
	if err != nil {
		t.Fatal(err)
	}

	dir, err := os.MkdirTemp("/tmp", "nml-h-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	cfg := config.IngestorRuntimeConfig{Mode: "live", ContinuousAdmission: filepath.Join(dir, "lease.json"),
		DatasetEpoch: "trial", AdmissionMountID: "8:1", AdmissionPGSystemID: "42"}
	attempts := make(chan time.Time, 8)
	admission := &continuousAdmission{config: cfg, attempts: attempts,
		slot: make(chan struct{}, 1), available: func() (uint64, error) { return continuousMinimumFree, nil }}
	processor, err := live.NewProcessor(nil, s, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	processor.SetLifecycleRehearsal(trial, nil)
	r := runner{eventStore: s, processor: processor, kinds: []int{0, 1}, admission: admission}
	allow := true
	writeContinuousLease(t, cfg.ContinuousAdmission, continuousLease{"trial", "8:1", "42", time.Now(), &allow})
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
	go func() {
		stopped <- hydration.ServeLookupAdmission(ctx, listener, 0, r.admitProfileObservation, r.admitEventObservation, false)
	}()
	client, err := hydration.NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	profile := func(age time.Duration, content, origin string) readmodel.ObservedProfile {
		created := now.Add(-age).Unix()
		pubkey, id, raw := rehearsalSignedEvent(t, 12, created, 0, content)
		return readmodel.ObservedProfile{
			Profile:           readmodel.Profile{Pubkey: pubkey, MetadataEventID: id, MetadataCreatedAt: created},
			RelayObservations: []readmodel.RelayEventObservation{{RawJSON: raw, RelayURL: origin, ObservedAt: now}},
		}
	}
	old := profile(time.Minute, `{"name":"earlier observed profile"}`, "wss://one.example")
	newer := profile(30*time.Second, `{"name":"new signed profile"}`, "wss://one.example")
	submit := func(input readmodel.ObservedProfile) error {
		attempts <- time.Now()
		return client.PersistFallbackProfile(ctx, input)
	}
	for _, input := range []readmodel.ObservedProfile{old, newer} {
		if err := submit(input); err != nil {
			t.Fatal(err)
		}
	}
	old.RelayObservations[0].RelayURL = "wss://two.example"
	if err := submit(old); err != nil {
		t.Fatalf("committed superseded proof lost a valid sighting: %v", err)
	}
	unseen := profile(2*time.Minute, `{"name":"late obsolete profile"}`, "wss://two.example")
	if err := submit(unseen); err == nil {
		t.Fatal("socket acknowledged an unpersisted late version")
	}
	wrong := profile(10*time.Second, `{"name":"mismatched profile request"}`, "wss://two.example")
	wrong.MetadataCreatedAt--
	if err := submit(wrong); err == nil {
		t.Fatal("socket accepted a receipt that disagreed with its signed timestamp")
	}
	var events, origins, checkpoints int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM events WHERE kind=0),
		(SELECT count(*) FROM event_relays WHERE event_id=$1), (SELECT count(*) FROM ingest_checkpoints)`, old.MetadataEventID).
		Scan(&events, &origins, &checkpoints); err != nil || events != 2 || origins != 2 || checkpoints != 0 {
		t.Fatalf("profile evidence: events=%d origins=%d checkpoints=%d: %v", events, origins, checkpoints, err)
	}
}
