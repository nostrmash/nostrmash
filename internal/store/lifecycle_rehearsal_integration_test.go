package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	ingestorruntime "github.com/nostrmash/nostrmash/internal/ingestor/runtime"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/replay"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func lifecycleFixture(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := dbtest.SetupSchemaPool(t, t.Context(), dbtest.DatabaseURL(t, "lifecycle rehearsal"), "lifecycle_trial")
	derivationbootstrap.MustMigrate(t, t.Context(), pool, "lifecycle-rehearsal")

	return pool
}

func lifecycleFixturePolicy(t *testing.T, generation int, preset, overrides string) lifecycle.Effective {
	t.Helper()
	policy, err := config.ResolveLifecyclePolicy([]byte(fmt.Sprintf(`{"version":1,"generation":%d,"preset":%q,"capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}%s}`,
		generation, preset, overrides)))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func lifecycleFixtureCustody(pins ...string) []store.LifecycleCustodyEvidence {
	now := time.Now().UTC()
	owners := []string{"creator", "enforcement", "financial", "user_references"}
	evidence := make([]store.LifecycleCustodyEvidence, 0, len(owners))
	for _, owner := range owners {
		evidence = append(evidence, store.LifecycleCustodyEvidence{Owner: owner, Before: now, ValidUntil: now.Add(time.Hour)})
	}
	evidence[0].EventIDs = pins
	return evidence
}

func openLifecycleFixture(t *testing.T, pool *pgxpool.Pool, prior *store.LifecycleRehearsal, generation int, preset, overrides string, custody bool, pins ...string) *store.LifecycleRehearsal {
	t.Helper()
	var evidence []store.LifecycleCustodyEvidence
	if custody {
		evidence = lifecycleFixtureCustody(pins...)
	}
	r, err := store.NewPostgresStore(pool).InstallLifecycleRehearsal(t.Context(), prior,
		lifecycleFixturePolicy(t, generation, preset, overrides), evidence)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func lifecycleSigned(t *testing.T, kind int, created time.Time, content string, tags ...[]string) (string, []byte) {
	t.Helper()
	private, public := btcec.PrivKeyFromBytes([]byte("disposable lifecycle fixture key"))
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(public))
	tags = append([][]string{}, tags...)
	payload, err := json.Marshal([]any{0, pubkey, created.Unix(), kind, tags, content})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	id := hex.EncodeToString(digest[:])
	sig, err := schnorr.Sign(private, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{"id": id, "pubkey": pubkey, "created_at": created.Unix(),
		"kind": kind, "tags": tags, "content": content, "sig": hex.EncodeToString(sig.Serialize())})
	if err != nil {
		t.Fatal(err)
	}
	return id, raw
}

func lifecycleIngest(t *testing.T, trial *store.LifecycleRehearsal, raw []byte, seen time.Time, disposition string, inserted bool) {
	t.Helper()
	result, err := trial.Ingest(t.Context(), store.LifecycleIntake{Path: lifecycle.Background,
		RelayURL: "wss://relay.example.com", Payload: raw, SeenAt: seen})
	if err != nil || result.Disposition != disposition || result.Inserted != inserted {
		t.Fatalf("intake want %s/%t, got %+v: %v", disposition, inserted, result, err)
	}
}

func assertLifecycleCount(t *testing.T, pool *pgxpool.Pool, expected int, query string, args ...any) {
	t.Helper()
	var count int
	if err := pool.QueryRow(t.Context(), query, args...).Scan(&count); err != nil || count != expected {
		t.Fatalf("count want %d, got %d: %v", expected, count, err)
	}
}

func TestLifecycleRehearsalActivityRequiresFreshPublicLiveCommit(t *testing.T) {
	pool := lifecycleFixture(t)
	asOf := time.Now().UTC().Truncate(time.Second)
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":2,"generation":1,"preset":"balanced","capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}}`))
	if err != nil {
		t.Fatal(err)
	}
	trial, err := store.NewPostgresStore(pool).InstallLifecycleRehearsal(t.Context(), nil, policy, lifecycleFixtureCustody())
	if err != nil {
		t.Fatal(err)
	}
	_, raw := lifecycleSigned(t, 1, asOf.Add(-time.Minute), "new live note")
	_, stored := lifecycleSigned(t, 1, asOf, "stored subscription payload")
	_, delayed := lifecycleSigned(t, 1, asOf.Add(-72*time.Hour), "delayed live note")
	_, protected := lifecycleSigned(t, 1, asOf, "not a public signal", []string{"-"})
	for _, tc := range []struct {
		name        string
		raw         []byte
		live        bool
		wantsSignal bool
	}{
		{"first live note", raw, true, true},
		{"verified duplicate", raw, true, false},
		{"subscription replay", stored, false, false},
		{"delayed delivery", delayed, true, false},
		{"protected event", protected, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := trial.Ingest(t.Context(), store.LifecycleIntake{Path: lifecycle.Background,
				RelayURL: "wss://relay.example.com", Payload: tc.raw, SeenAt: asOf, LiveObservation: tc.live})
			if err != nil {
				t.Fatal(err)
			}
			if (result.Activity != nil) != tc.wantsSignal {
				t.Fatalf("unexpected activity signal %+v for %s", result.Activity, result.Disposition)
			}
			if result.Activity != nil && (!result.Inserted || !result.Activity.At.Equal(asOf.Add(-time.Minute))) {
				t.Fatalf("activity drifted from signed timestamp or commit: %+v", result)
			}
		})
	}
}

func TestLifecycleRehearsalIntakeAndDerivation(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	asOf := time.Now().UTC().Truncate(time.Second)
	p := openLifecycleFixture(t, pool, nil, 1, "balanced", `,"features":{"primal_compatibility":false,"live_activities":false,"polls_and_goals":false},"acquisition":{"0":"current_state","1311":"disabled"}`, true)
	project := derivation.NewHandlers(pool)
	// Both accepted current and full lanes store immutable signed originals.
	winner, current := lifecycleSigned(t, 0, asOf.Add(-time.Hour), `{"name":"new"}`)
	older, stale := lifecycleSigned(t, 0, asOf.Add(-2*time.Hour), `{"name":"old"}`)
	lifecycleIngest(t, p, current, asOf, "canonical", true)
	// A pending signed winner is authoritative for ordering before the
	// existing projector has caught up.
	lifecycleIngest(t, p, stale, asOf, "superseded", false)
	if err := project.UpdateReplaceableState(ctx, winner); err != nil {
		t.Fatal(err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM replaceable_state WHERE event_id=$1", winner)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", older)

	censusID, census := lifecycleSigned(t, 1244, asOf, "count once")
	lifecycleIngest(t, p, census, asOf, "census", true)
	lifecycleIngest(t, p, census, asOf, "census", false)
	assertLifecycleCount(t, pool, 1, "SELECT event_count FROM kind_activity_daily WHERE kind=1244")
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", censusID)

	disabledID, disabled := lifecycleSigned(t, 1311, asOf, "disabled chat")
	lifecycleIngest(t, p, disabled, asOf, "outside_scope", false)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", disabledID)

	groupID, group := lifecycleSigned(t, 9, asOf, "group message", []string{"h", "test"})
	pollID, poll := lifecycleSigned(t, 1068, asOf, "poll question", []string{"option", "one", "One choice"})
	lifecycleIngest(t, p, group, asOf, "canonical", true)
	lifecycleIngest(t, p, poll, asOf, "canonical", true)
	worker, err := project.WithSurfaceLifecycleRehearsal(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{pollID, groupID} {
		job := derivation.Job{JobType: derivation.JobTypeDeriveEventBundle,
			Payload: json.RawMessage(fmt.Sprintf(`{"event_id":%q}`, id))}
		if err := derivation.ProcessJob(ctx, worker, job); err != nil {
			t.Fatal(err)
		}
	}
	repairLifecycleSurface(t, worker, pollID)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM group_messages WHERE event_id=$1", groupID)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM polls WHERE event_id=$1", pollID)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", pollID)

	cache := openLifecycleFixture(t, pool, p, 2, "compact", `,"features":{"search_and_discovery":false,"primal_compatibility":false,"engagement":false,"conversations":false,"creator_analytics":false},"acquisition":{"1":"on_demand"}`, true)
	noteID, note := lifecycleSigned(t, 1, asOf, "verified lookup")
	lifecycleIngest(t, cache, note, asOf, "outside_scope", false)
	lookup := store.LifecycleIntake{Path: lifecycle.EventLookup, RelayURL: "wss://relay.example.com", RequestedID: noteID, Payload: note, SeenAt: time.Now().UTC()}
	result, err := cache.Ingest(ctx, lookup)
	if err != nil || result.Disposition != "lookup_only" || result.Inserted || len(result.Signed) == 0 {
		t.Fatalf("lookup=%+v %v", result, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", noteID)
	lookup.RequestedID = pollID
	if _, err := cache.Ingest(ctx, lookup); !errors.Is(err, readmodel.ErrEventWithheld) {
		t.Fatalf("different signed ID accepted: %v", err)
	}
	if err := worker.ProjectSurfaces(ctx, pollID); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale worker could write: %v", err)
	}
	// Re-enable the feature under the new authority and replay the retained
	// signed poll, without fabricating coverage for the disabled interval.
	nextWorker, err := project.WithSurfaceLifecycleRehearsal(cache)
	if err != nil {
		t.Fatal(err)
	}
	repairLifecycleSurface(t, nextWorker, pollID)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM polls WHERE event_id=$1", pollID)
}

func TestLifecycleRehearsalCheckpointScopeAndGeneration(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	first := openLifecycleFixture(t, pool, nil, 1, "balanced", "", true)
	primary, census, group := first.LiveSubscription()
	if !slices.Contains(primary, 0) || slices.Contains(primary, 1244) || !slices.Contains(census, 1244) {
		t.Fatalf("primary and census filters overlap or lost their inputs: %v / %v", primary, census)
	}
	const relayURL = "wss://relay.example.com"
	resolve := func(p *store.LifecycleRehearsal, group string, strategy string, since int64) {
		t.Helper()
		resolver, err := live.NewResumeSinceResolver(p, group, 600, 5)
		if err != nil {
			t.Fatal(err)
		}
		resolution, err := resolver.ResolveSince(ctx, relayURL)
		if err != nil || resolution.Strategy != strategy || since != 0 && resolution.Since != since {
			t.Fatalf("resume %s: %+v %v", strategy, resolution, err)
		}
	}
	resolve(first, group, "bootstrap_lookback", 0)
	tracker, err := live.NewCheckpointTracker(nil, first, group, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	created := now.Add(-time.Minute)
	id, raw := lifecycleSigned(t, 0, created, `{"name":"verified checkpoint"}`)
	observation := store.LifecycleIntake{Path: lifecycle.Background, RelayURL: relayURL, Payload: raw, SeenAt: now}
	receipt, err := first.Ingest(ctx, observation)
	if err != nil || receipt.VerifiedID != id || receipt.VerifiedCreatedAt != created.Unix() {
		t.Fatalf("verified checkpoint receipt: %+v %v", receipt, err)
	}
	if err := tracker.MarkEventProcessed(ctx, relayURL, receipt.VerifiedID, receipt.VerifiedCreatedAt); err != nil {
		t.Fatal(err)
	}
	resolve(first, group, "checkpoint", created.Unix()-5)

	second := openLifecycleFixture(t, pool, first, 2, "balanced", `,"retention":{"canonical_background":{"mode":"finite","days":180}}`, true)
	_, _, secondGroup := second.LiveSubscription()
	if secondGroup != group || second.CensusCheckpointGroup() != first.CensusCheckpointGroup() {
		t.Fatal("retention-only change rotated live checkpoints")
	}
	resolve(second, secondGroup, "checkpoint", created.Unix()-5)
	if err := tracker.MarkEventProcessed(ctx, relayURL, id, now.Unix()); err != nil {
		t.Fatal(err)
	}
	if err := tracker.FlushRelay(ctx, relayURL); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale tracker overwrote the new writer's checkpoint: %v", err)
	}
	resolve(second, secondGroup, "checkpoint", created.Unix()-5)

	third := openLifecycleFixture(t, pool, second, 3, "balanced", `,"acquisition":{"0":"current_state"}`, true)
	newPrimary, _, thirdGroup := third.LiveSubscription()
	if thirdGroup == group || !slices.Equal(primary, newPrimary) || third.CensusCheckpointGroup() != first.CensusCheckpointGroup() {
		t.Fatal("a primary acquisition change did not rotate only the primary cursor")
	}
	resolve(third, thirdGroup, "bootstrap_lookback", 0)
	_, observation.Payload = lifecycleSigned(t, 0, created.Add(-time.Minute), `{"name":"obsolete"}`)
	observed, err := third.Ingest(ctx, observation)
	if err != nil || observed.Disposition != "superseded" || observed.VerifiedID != "" {
		t.Fatalf("superseded receipt offered checkpoint progress: %+v %v", observed, err)
	}
	wrong := append([]byte{}, raw...)
	wrong[len(wrong)-1] = 'x'
	observation.Payload = wrong
	if result, err := third.Ingest(ctx, observation); err == nil || result.VerifiedID != "" {
		t.Fatalf("invalid payload offered checkpoint progress: %+v %v", result, err)
	}
}

func TestLifecycleRehearsalSurfaceWithOneConnection(t *testing.T) {
	ctx := t.Context()
	cfg := lifecycleFixture(t).Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	trial := openLifecycleFixture(t, pool, nil, 1, "balanced", "", true)
	now := time.Now().UTC()
	id, poll := lifecycleSigned(t, 1068, now, "single connection poll", []string{"option", "one", "One choice"})
	lifecycleIngest(t, trial, poll, now, "canonical", true)
	worker, err := derivation.NewHandlers(pool).WithSurfaceLifecycleRehearsal(trial)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ProjectSurfaces(ctx, id); err != nil {
		t.Fatal(err)
	}
	repairLifecycleSurface(t, worker, id)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM polls WHERE event_id=$1", id)
}

func repairLifecycleSurface(t *testing.T, h *derivation.Handlers, eventID string) {
	t.Helper()
	ctx := t.Context()
	run, err := h.TriggerProjectionRebuild(ctx, derivation.TriggerProjectionRebuildParams{
		DerivationName: derivation.DerivationSurfaces,
		Scope:          derivation.ProjectionRebuildScope{Type: derivation.RebuildScopeEvent, EventID: eventID},
	})
	if err != nil {
		t.Fatal(err)
	}
	job := derivation.Job{JobType: derivation.JobTypeRebuildProjectionScope,
		Payload: json.RawMessage(fmt.Sprintf(`{"run_id":%d}`, run.ID))}
	if err := derivation.ProcessJob(ctx, h, job); err != nil {
		t.Fatal(err)
	}
}

func finishLifecycleNotes(t *testing.T, pool *pgxpool.Pool, ids ...string) {
	t.Helper()
	jobs := make([]string, len(ids))
	for i, id := range ids {
		jobs[i] = "derive_event_bundle:" + id
	}
	if _, err := pool.Exec(t.Context(), "UPDATE jobs SET status='succeeded' WHERE idempotency_key=ANY($1)", jobs); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "DELETE FROM pending_meilisearch_syncs WHERE event_id=ANY($1)", ids); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleRehearsalExpiryPreservesCustodyAndFencesReplay(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	asOf := time.Now().UTC().Truncate(time.Second)
	old := asOf.AddDate(0, 0, -135)
	delID, del := lifecycleSigned(t, 1, old, "unreferenced")
	parentID, parent := lifecycleSigned(t, 1, old, "parent")
	creatorID, creator := lifecycleSigned(t, 1, old, "creator source")
	pinID, pin := lifecycleSigned(t, 1, old, "protected proof")
	claimedID, claimed := lifecycleSigned(t, 1, old, "historical effect")
	pendingID, pending := lifecycleSigned(t, 1, old, "pending correction")
	taggedID, tagged := lifecycleSigned(t, 1, old, "unclassified signed dependency", []string{"custom", "fixture"})
	recentID, recent := lifecycleSigned(t, 1, old, "newly seen historical note")
	_, reply := lifecycleSigned(t, 1, asOf, "retained descendant", []string{"e", parentID, "", "reply"})
	p := openLifecycleFixture(t, pool, nil, 1, "balanced", "", false, pinID)
	for _, raw := range [][]byte{del, parent, creator, pin, claimed, pending, tagged} {
		lifecycleIngest(t, p, raw, old, "canonical", true)
	}
	lifecycleIngest(t, p, recent, asOf, "canonical", true)
	lifecycleIngest(t, p, reply, asOf, "canonical", true)
	finishLifecycleNotes(t, pool, delID, parentID, creatorID, pinID, claimedID, recentID, taggedID)
	if _, err := pool.Exec(ctx, "INSERT INTO creator_age_replay_targets(event_id,replay_until) VALUES ($1,$2)", creatorID, asOf.Unix()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO applied_stat_deltas(event_id,projection) VALUES ($1,'trial')", claimedID); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ExpireKind1(ctx, asOf, 32); err == nil {
		t.Fatal("expiry accepted incomplete custody")
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", delID)
	q := openLifecycleFixture(t, pool, p, 2, "balanced", "", true, pinID)
	result, err := q.ExpireKind1(ctx, asOf, 32)
	if err != nil || result.Expired != 1 || result.ClosedBefore != asOf.AddDate(0, 0, -90).Unix() ||
		result.ProtectedByReason["signed_tags"] != 1 || result.ProtectedByReason["creator"] != 1 ||
		result.ProtectedByReason["explicit"] != 1 || result.ProtectedJSONBytes == 0 {
		t.Fatalf("expiry=%+v err=%v", result, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", delID)
	for _, id := range []string{parentID, creatorID, pinID, claimedID, pendingID, recentID, taggedID} {
		assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", id)
	}
	lifecycleIngest(t, q, del, asOf, "closed_history", false)
	lifecycleIngest(t, q, parent, asOf, "canonical", false)
	lookup := store.LifecycleIntake{Path: lifecycle.EventLookup, RelayURL: "wss://relay.example.com",
		RequestedID: delID, Payload: del, SeenAt: time.Now()}
	found, err := q.Ingest(ctx, lookup)
	if err != nil || found.Disposition != "lookup_only" || found.Inserted {
		t.Fatalf("closed historical lookup=%+v %v", found, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", delID)
	missingReplyID, missingReply := lifecycleSigned(t, 1, asOf, "reply to expired note", []string{"e", delID, "", "reply"})
	replyReceipt, err := q.Ingest(ctx, store.LifecycleIntake{Path: lifecycle.Background,
		RelayURL: "wss://relay.example.com", Payload: missingReply, SeenAt: asOf})
	if err != nil || !replyReceipt.Inserted || !replyReceipt.MissingAncestors {
		t.Fatalf("reply with missing history did not disclose partial ancestry: %+v %v", replyReceipt, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", missingReplyID)
	proofID, proof := lifecycleSigned(t, 5, asOf, "delete expired signed note", []string{"e", delID})
	lifecycleIngest(t, q, proof, asOf, "canonical", true)
	lookup.SeenAt = time.Now()
	if _, err := q.Ingest(ctx, lookup); !errors.Is(err, readmodel.ErrEventWithheld) {
		t.Fatalf("pending signed deletion permitted an old relay lookup: %v", err)
	}
	if err := derivation.NewHandlers(pool).ProjectDeletionEvents(ctx, proofID); err != nil {
		t.Fatal(err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", proofID)
	lookup.SeenAt = time.Now()
	if _, err := q.Ingest(ctx, lookup); !errors.Is(err, readmodel.ErrEventWithheld) {
		t.Fatalf("expired source with a signed deletion returned by lookup: %v", err)
	}
	saturatedID, saturated := lifecycleSigned(t, 1, old, "heavily referenced old note")
	for i := 0; i < 33; i++ {
		_, mention := lifecycleSigned(t, 1, asOf, fmt.Sprintf("standalone mention %d", i),
			[]string{"e", saturatedID, "", "mention"})
		lifecycleIngest(t, q, mention, asOf, "canonical", true)
	}
	saturatedLookup, err := q.Ingest(ctx, store.LifecycleIntake{Path: lifecycle.EventLookup, RelayURL: "wss://relay.example.com",
		RequestedID: saturatedID, Payload: saturated, SeenAt: time.Now()})
	if err != nil || saturatedLookup.Disposition != "lookup_unresolved" || len(saturatedLookup.Signed) != 0 {
		t.Fatalf("bounded lookup confused unresolved proof with coverage: %+v %v", saturatedLookup, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", saturatedID)

	archive := openLifecycleFixture(t, pool, q, 3, "archive", "", true, pinID)
	if _, err := archive.Ingest(ctx, lookup); !errors.Is(err, readmodel.ErrEventWithheld) {
		t.Fatalf("unlimited policy restored a deleted event: %v", err)
	}
	kept, err := archive.ExpireKind1(ctx, asOf, 32)
	if err != nil || kept.Examined != 0 || kept.ClosedBefore != result.ClosedBefore {
		t.Fatalf("archive altered closed history: %+v %v", kept, err)
	}
}

func TestLifecycleRehearsalExpiryDefersToActiveGenerationWriter(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	asOf := time.Now().UTC().Truncate(time.Second)
	old := asOf.AddDate(0, 0, -135)
	id, raw := lifecycleSigned(t, 1, old, "eligible without the live writer")
	trial := openLifecycleFixture(t, pool, nil, 1, "balanced", "", true)
	lifecycleIngest(t, trial, raw, old, "canonical", true)
	finishLifecycleNotes(t, pool, id)

	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	writer := make(chan error, 1)
	go func() {
		writer <- trial.ProjectSurface(ctx, id, func(ctx context.Context, _ pgx.Tx, _ string) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case err := <-writer:
		t.Fatalf("writer could not acquire the generation: %v", err)
	}
	result, err := trial.ExpireKind1(ctx, asOf, 32)
	var locked *pgconn.PgError
	if !errors.As(err, &locked) || locked.Code != "55P03" || result.Expired != 0 {
		t.Fatalf("expiry did not defer behind the writer: %+v %v", result, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", id)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM lifecycle_rehearsal_policy WHERE closed_before=0")
	unblock()
	if err := <-writer; err != nil {
		t.Fatal(err)
	}
	next := openLifecycleFixture(t, pool, trial, 2, "archive", "", true)
	if _, err := trial.ExpireKind1(ctx, asOf, 32); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale expiry remained active: %v", err)
	}
	result, err = next.ExpireKind1(ctx, asOf, 32)
	if err != nil || result.Examined != 0 || result.ClosedBefore != 0 {
		t.Fatalf("archive performed finite lifecycle work after the cut: %+v %v", result, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", id)
}

func TestLifecycleRehearsalPersistentCursorAndCustody(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	db := store.NewPostgresStore(pool)
	asOf := time.Now().UTC().Truncate(time.Second)
	policy := lifecycleFixturePolicy(t, 1, "balanced", "")
	pinnedAt := asOf.AddDate(0, 0, -140)
	pinned, pinnedRaw := lifecycleSigned(t, 1, pinnedAt, "financial and creator witness")
	missingCoverage := lifecycleFixtureCustody(pinned)
	missingCoverage[1].Before = asOf.AddDate(0, 0, -91)
	trial, err := db.InstallLifecycleRehearsal(ctx, nil, policy, missingCoverage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.InstallLifecycleRehearsal(ctx, nil, policy, nil); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("bootstrap overwrote live custody: %v", err)
	}
	lifecycleIngest(t, trial, pinnedRaw, pinnedAt, "canonical", true)
	finishLifecycleNotes(t, pool, pinned)
	var eligibleIDs []string
	for _, age := range []int{150, 135, 125} {
		at := asOf.AddDate(0, 0, -age)
		id, raw := lifecycleSigned(t, 1, at, fmt.Sprintf("eligible %d", age))
		lifecycleIngest(t, trial, raw, at, "canonical", true)
		eligibleIDs = append(eligibleIDs, id)
	}
	finishLifecycleNotes(t, pool, eligibleIDs...)
	if _, err := trial.ExpireKind1(ctx, asOf, 1); err == nil {
		t.Fatal("an owner inventory too old for this cutoff permitted expiry")
	}
	assertLifecycleCount(t, pool, 4, "SELECT count(*) FROM events WHERE kind=1")

	nextPolicy := lifecycleFixturePolicy(t, 2, "balanced", "")
	custody := lifecycleFixtureCustody(pinned)
	custody[2].EventIDs = []string{pinned}
	next, err := db.InstallLifecycleRehearsal(ctx, trial, nextPolicy, custody)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.InstallLifecycleRehearsal(ctx, trial, lifecycleFixturePolicy(t, 3, "archive", ""), nil); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale owner replaced a newer generation: %v", err)
	}
	first, err := next.ExpireKind1(ctx, asOf, 1)
	if err != nil || first.Complete || first.ExaminedTotal != 1 || first.ExpiredTotal != 1 {
		t.Fatalf("first page: %+v %v", first, err)
	}
	if _, err := next.ExpireKind1(ctx, asOf.Add(-time.Hour), 1); err == nil {
		t.Fatal("a different cutoff reused the current cursor")
	}
	reopened, err := db.OpenLifecycleRehearsal(ctx, nextPolicy)
	if err != nil {
		t.Fatal(err)
	}
	second, err := reopened.ExpireKind1(ctx, asOf, 1)
	if err != nil || second.ExaminedTotal != 2 || second.ExpiredTotal != 1 || second.ProtectedByReason["explicit"] != 1 {
		t.Fatalf("resumed pinned page: %+v %v", second, err)
	}
	finished, err := reopened.ExpireKind1(ctx, asOf, 4)
	if err != nil || !finished.Complete || finished.ExaminedTotal != 4 || finished.ExpiredTotal != 3 {
		t.Fatalf("final page: %+v %v", finished, err)
	}
	retry, err := next.ExpireKind1(ctx, asOf, 4)
	if err != nil || !retry.Complete || retry.Examined != 0 || retry.Expired != 0 || retry.ExpiredTotal != 3 {
		t.Fatalf("completed retry: %+v %v", retry, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE kind=1 AND id=$1", pinned)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE kind=1")
}

func TestLifecycleRehearsalSnapshotsEffectivePolicy(t *testing.T) {
	pool := lifecycleFixture(t)
	p := openLifecycleFixture(t, pool, nil, 1, "balanced", "", true)
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":1,"generation":1,"preset":"balanced","capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}}`))
	if err != nil {
		t.Fatal(err)
	}
	owned, err := store.NewPostgresStore(pool).OpenLifecycleRehearsal(t.Context(), policy)
	if err != nil {
		t.Fatal(err)
	}
	policy.Acquisition[1] = lifecycle.Disabled
	*policy.Retention[lifecycle.Canonical].Days = 1
	if _, err := store.NewPostgresStore(pool).OpenLifecycleRehearsal(t.Context(), policy); err == nil {
		t.Fatal("digest admitted different policy contents")
	}
	_, note := lifecycleSigned(t, 1, time.Now(), "snapshot holder")
	lifecycleIngest(t, owned, note, time.Now(), "canonical", true)
	lifecycleIngest(t, p, note, time.Now(), "canonical", false)
}

func TestLifecycleRehearsalClockAlternatives(t *testing.T) {
	for _, tc := range []struct {
		preset    string
		overrides string
		want      int64
	}{
		{"compact", "", 3},
		{"balanced", "", 2},
		{"balanced", `,"retention":{"canonical_background":{"mode":"finite","days":180}}`, 1},
		{"archive", "", 0},
		{"balanced", `,"retention":{"canonical_background":{"mode":"unlimited"}}`, 0},
	} {
		t.Run(tc.preset+tc.overrides, func(t *testing.T) {
			pool := lifecycleFixture(t)
			p := openLifecycleFixture(t, pool, nil, 1, tc.preset, tc.overrides, true)
			asOf := time.Now().UTC().Truncate(time.Second)
			for _, age := range []int{45, 120, 210} {
				at := asOf.AddDate(0, 0, -age)
				id, raw := lifecycleSigned(t, 1, at, fmt.Sprintf("note aged %d days", age))
				lifecycleIngest(t, p, raw, at, "canonical", true)
				finishLifecycleNotes(t, pool, id)
			}
			examined, err := p.ExpireKind1(t.Context(), asOf, 32)
			if err != nil || examined.Expired != tc.want {
				t.Fatalf("expiry=%+v err=%v", examined, err)
			}
		})
	}
}

func TestLifecycleRehearsalFencesDurableProposalAfterTransition(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	db := store.NewPostgresStore(pool)
	first := lifecycleFixturePolicy(t, 1, "balanced", "")
	state, err := store.ProposeLifecyclePolicy(ctx, pool, first, store.LifecycleProposalRef{})
	if err != nil {
		t.Fatal(err)
	}
	from := state.Proposed.LifecycleProposalRef
	prior, err := db.InstallProposedLifecycleRehearsal(ctx, nil, from)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.OpenLifecycleRehearsal(ctx, first); err == nil {
		t.Fatal("an environment policy opened a proposal-owned rehearsal")
	}
	seen := time.Now().UTC()
	_, note := lifecycleSigned(t, 1, seen, "old process accepted its current generation")
	lifecycleIngest(t, prior, note, seen, "canonical", true)
	archive := lifecycleFixturePolicy(t, 2, "archive", "")
	state, err = store.ProposeLifecyclePolicy(ctx, pool, archive, from)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.OpenProposedLifecycleRehearsal(ctx, from); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("a superseded proposal reopened: %v", err)
	}
	id, raw := lifecycleSigned(t, 1, seen, "new process must own this event")
	if _, err := prior.Ingest(ctx, store.LifecycleIntake{Path: lifecycle.Background, RelayURL: "wss://relay.example.com", Payload: raw, SeenAt: seen}); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale process did not stop at the durable fence: %v", err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", id)
	to := state.Proposed.LifecycleProposalRef
	if _, err := db.InstallProposedLifecycleRehearsal(ctx, prior, to); err != nil {
		t.Fatal(err)
	}
	current, err := db.OpenProposedLifecycleRehearsal(ctx, to)
	if err != nil {
		t.Fatal(err)
	}
	lifecycleIngest(t, current, raw, seen, "canonical", true)
	state, err = store.ReadLifecycleAuthority(ctx, pool)
	if err != nil || state.ActiveGeneration != 0 || state.AppliedPolicy != "legacy" {
		t.Fatalf("rehearsal modified actual serving policy: %+v %v", state, err)
	}
}

func TestLifecycleProposalReplayStartup(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	policy := lifecycleFixturePolicy(t, 1, "balanced", `,"features":{"primal_compatibility":false,"live_activities":false,"polls_and_goals":false},"acquisition":{"0":"current_state","1311":"disabled"}`)
	authority, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{})
	if err != nil {
		t.Fatal(err)
	}
	trial, err := store.NewPostgresStore(pool).InstallProposedLifecycleRehearsal(ctx, nil, authority.Proposed.LifecycleProposalRef)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	profileID, profile := lifecycleSigned(t, 0, now, `{"name":"new"}`)
	supersededID, superseded := lifecycleSigned(t, 0, now.Add(-time.Hour), `{"name":"old"}`)
	noteID, note := lifecycleSigned(t, 1, now, "ordinary note")
	censusID, census := lifecycleSigned(t, 1244, now, "count once")
	disabledID, disabled := lifecycleSigned(t, 1311, now, "disabled live message")
	pollID, poll := lifecycleSigned(t, 1068, now, "poll retained without optional projection", []string{"option", "one", "One choice"})
	path := filepath.Join(t.TempDir(), "replay.ndjson")
	fixture, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	encoder := json.NewEncoder(fixture)
	for _, payload := range [][]byte{profile, superseded, note, census, disabled, poll} {
		if err := encoder.Encode(replay.FixtureEntry{RelayURL: "wss://relay.example.com", Payload: payload}); err != nil {
			_ = fixture.Close()
			t.Fatal(err)
		}
	}
	if err := fixture.Close(); err != nil {
		t.Fatal(err)
	}
	dsn, err := url.Parse(pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	params := dsn.Query()
	params.Set("search_path", pool.Config().ConnConfig.RuntimeParams["search_path"])
	dsn.RawQuery = params.Encode()
	cfg := config.IngestorConfig{
		Shared:  config.SharedConfig{Database: config.DatabaseConfig{URL: dsn.String()}},
		Runtime: config.IngestorRuntimeConfig{Mode: "replay"},
		Replay:  config.ReplayConfig{FixturePath: path, ProposalDigest: policy.Digest},
	}
	if err := ingestorruntime.Run(ctx, nil, cfg, ingestorruntime.BuildInfo{}); err != nil {
		t.Fatal(err)
	}
	if err := ingestorruntime.Run(ctx, nil, cfg, ingestorruntime.BuildInfo{}); err != nil {
		t.Fatalf("restart and replay: %v", err)
	}
	assertLifecycleCount(t, pool, 3, "SELECT count(*) FROM events WHERE id=ANY($1)", []string{profileID, noteID, pollID})
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=ANY($1)", []string{supersededID, censusID, disabledID})
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM replaceable_state WHERE event_id=$1", profileID)
	assertLifecycleCount(t, pool, 1, "SELECT event_count FROM kind_activity_daily WHERE kind=1244")
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM polls WHERE event_id=$1", pollID)
	archive := lifecycleFixturePolicy(t, 2, "archive", "")
	next, err := store.ProposeLifecyclePolicy(ctx, pool, archive, authority.Proposed.LifecycleProposalRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := ingestorruntime.Run(ctx, nil, cfg, ingestorruntime.BuildInfo{}); !errors.Is(err, store.ErrLifecycleProposalChanged) {
		t.Fatalf("starting replay with a superseded proposal: %v", err)
	}
	cfg.Replay.ProposalDigest = archive.Digest
	if err := ingestorruntime.Run(ctx, nil, cfg, ingestorruntime.BuildInfo{}); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("starting without the exact installed proposal generation: %v", err)
	}
	if _, err := store.NewPostgresStore(pool).InstallProposedLifecycleRehearsal(ctx, trial, next.Proposed.LifecycleProposalRef); err != nil {
		t.Fatal(err)
	}
	if err := ingestorruntime.Run(ctx, nil, cfg, ingestorruntime.BuildInfo{}); err != nil {
		t.Fatalf("starting with the newly installed proposal: %v", err)
	}
	// An exact retry is not a request to reconstruct history for a feature
	// enabled by a later generation.
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM polls WHERE event_id=$1", pollID)

	cfg.Shared.MigrateOnBoot = true
	if err := ingestorruntime.Run(ctx, nil, cfg, ingestorruntime.BuildInfo{}); err == nil {
		t.Fatal("proposal replay allowed automatic migrations")
	}
}

func TestLifecycleLookupReportsTransitiveAncestryCoverage(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	trial := openLifecycleFixture(t, pool, nil, 1, "balanced", "", false)
	root, rootRaw := lifecycleSigned(t, 1, now, "existing thread root")
	parent, parentRaw := lifecycleSigned(t, 1, now, "only the parent link is in the new reply", []string{"e", root, "", "reply"})
	child, childRaw := lifecycleSigned(t, 1, now, "incoming reply", []string{"e", parent, "", "reply"})
	lifecycleIngest(t, trial, parentRaw, now, "canonical", true)
	request := store.LifecycleIntake{Path: lifecycle.EventLookup, RequestedID: child, Payload: childRaw,
		SeenAt: time.Now().UTC(), RelayURL: "wss://relay.example.com"}
	check := func(expectedGap bool) {
		t.Helper()
		got, err := trial.Ingest(ctx, request)
		if err != nil || got.Disposition != "canonical" || got.MissingAncestors != expectedGap {
			t.Fatalf("expected ancestry gap=%t, got %+v: %v", expectedGap, got, err)
		}
	}
	check(true)
	lifecycleIngest(t, trial, rootRaw, now, "canonical", true)
	check(false)
	_, deletion := lifecycleSigned(t, 5, now, "signed deletion before its projection", []string{"e", root})
	lifecycleIngest(t, trial, deletion, now, "canonical", true)
	check(true)

	// An ancestor beyond the work budget must be reported as partial even if
	// every signed source has already arrived.
	previous, first := lifecycleSigned(t, 1, now, "deep chain root")
	lifecycleIngest(t, trial, first, now, "canonical", true)
	for depth := 0; depth < 16; depth++ {
		id, raw := lifecycleSigned(t, 1, now, fmt.Sprintf("ancestor %d", depth), []string{"e", previous, "", "reply"})
		lifecycleIngest(t, trial, raw, now, "canonical", true)
		previous = id
	}
	request.RequestedID, request.Payload = lifecycleSigned(t, 1, now, "deep child", []string{"e", previous, "", "reply"})
	request.SeenAt = time.Now().UTC()
	check(true)
}

func TestLifecycleArchiveKeepsSignedHistoryAndShorterProvenanceClock(t *testing.T) {
	pool := lifecycleFixture(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	archive := openLifecycleFixture(t, pool, nil, 1, "archive", "", false)
	first := now.AddDate(0, 0, -180)
	id, raw := lifecycleSigned(t, 1, first, "archive keeps signed content after secondary observations age")
	lifecycleIngest(t, archive, raw, first, "canonical", true)
	if _, err := pool.Exec(ctx, `INSERT INTO event_relays (event_id,relay_url,seen_at,pubkey)
		SELECT id,s.relay,s.seen_at,pubkey FROM events
		CROSS JOIN (VALUES ('wss://rollout.example',$2::timestamptz),('wss://recent.example',$3::timestamptz),
		                   ('wss://boundary.example',$4::timestamptz)) s(relay,seen_at) WHERE id=$1`,
		id, now.Add(-30*time.Hour), now.Add(-6*time.Hour), now.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if removed, err := archive.ExpireSecondaryProvenance(ctx, now, 24*time.Hour, 1); err != nil || removed != 1 {
		t.Fatalf("secondary sightings removed %d: %v", removed, err)
	}
	if removed, err := archive.ExpireSecondaryProvenance(ctx, now, 24*time.Hour, 1); err != nil || removed != 0 {
		t.Fatalf("same-cutoff retry removed %d: %v", removed, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", id)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM event_relays WHERE event_id=$1 AND is_first_seen AND seen_at=$2", id, first)
	assertLifecycleCount(t, pool, 3, "SELECT count(*) FROM event_relays WHERE event_id=$1", id)
	_ = openLifecycleFixture(t, pool, archive, 2, "compact", "", false)
	if _, err := archive.ExpireSecondaryProvenance(ctx, now, 24*time.Hour, 1); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("secondary expiry accepted a stale generation: %v", err)
	}
}

func TestLifecycleArchiveGroomsOnlyAgedSQLSearchBodies(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	archive := openLifecycleFixture(t, pool, nil, 1, "archive", "", false)
	body := strings.Repeat("a", 400)
	old := now.AddDate(0, 0, -180)
	id, raw := lifecycleSigned(t, 1, old, body)
	lifecycleIngest(t, archive, raw, old, "canonical", true)
	if _, err := pool.Exec(ctx, `INSERT INTO search_documents(entity_type,entity_id,body,freshness)
		VALUES ('note',$1,$2,$3), ('note','second',$2,$4), ('note','at-cutoff',$2,$5), ('profile','profile',$2,$3)
		ON CONFLICT (entity_type,entity_id) DO UPDATE SET body=EXCLUDED.body, freshness=EXCLUDED.freshness`,
		id, body, old, now.AddDate(0, 0, -20), now.AddDate(0, 0, -14)); err != nil {
		t.Fatal(err)
	}
	const existingWindow = 30 * 24 * time.Hour
	cut := now.Add(-time.Hour)
	if trimmed, more, err := archive.TrimAgedSearchNoteBodies(ctx, cut, existingWindow, 1); err != nil || trimmed != 1 || !more {
		t.Fatalf("initial page trimmed=%d more=%v err=%v", trimmed, more, err)
	}
	if _, _, err := archive.TrimAgedSearchNoteBodies(ctx, now, existingWindow, 1); err == nil {
		t.Fatal("an in-progress page accepted another cutoff")
	}
	archive, err := store.NewPostgresStore(pool).OpenLifecycleRehearsal(ctx, lifecycleFixturePolicy(t, 1, "archive", ""))
	if err != nil {
		t.Fatal(err)
	}
	if trimmed, more, err := archive.TrimAgedSearchNoteBodies(ctx, cut, existingWindow, 2); err != nil || trimmed != 1 || more {
		t.Fatalf("resumed page trimmed=%d more=%v err=%v", trimmed, more, err)
	}
	if trimmed, more, err := archive.TrimAgedSearchNoteBodies(ctx, now, existingWindow, 2); err != nil || trimmed != 0 || more {
		t.Fatalf("at cutoff trimmed=%d more=%v err=%v", trimmed, more, err)
	}
	assertLifecycleCount(t, pool, 2, "SELECT count(*) FROM search_documents WHERE length(body)=280 AND entity_type='note'")
	assertLifecycleCount(t, pool, 2, "SELECT count(*) FROM search_documents WHERE length(body)=400")
	if trimmed, more, err := archive.TrimAgedSearchNoteBodies(ctx, now, 7*24*time.Hour, 2); err != nil || trimmed != 1 || more {
		t.Fatalf("existing shorter clock trimmed=%d more=%v err=%v", trimmed, more, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1 AND content=$2 AND raw_json->>'content'=$2", id, body)
	_ = openLifecycleFixture(t, pool, archive, 2, "balanced", "", false)
	if _, _, err := archive.TrimAgedSearchNoteBodies(ctx, now, existingWindow, 2); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("search body trim accepted a stale generation: %v", err)
	}
}
