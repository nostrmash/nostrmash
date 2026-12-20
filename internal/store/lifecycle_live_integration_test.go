package store_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecycleLiveReceiptAndCheckpointFence(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	s := store.NewPostgresStore(pool)
	open := func() *store.LiveLifecycle {
		t.Helper()
		writer, err := s.OpenLiveLifecycle(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return writer
	}
	legacy := open()
	first := lifecycleFixturePolicy(t, 1, "balanced", "")
	next := lifecycleFixturePolicy(t, 2, "balanced", "")
	for i, candidate := range []lifecycle.Effective{first, next} {
		var previous store.LifecycleProposalRef
		if i == 1 {
			previous = store.LifecycleProposalRef{Generation: first.Generation, Digest: first.Digest}
		}
		if _, err := store.ProposeLifecyclePolicy(ctx, pool, candidate, previous); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
	  ALTER TABLE events ENABLE TRIGGER lifecycle_write_barrier;
	  ALTER TABLE event_relays ENABLE TRIGGER lifecycle_write_barrier;
	  ALTER TABLE kind_census_events ENABLE TRIGGER lifecycle_write_barrier;
	  ALTER TABLE ingest_checkpoints ENABLE TRIGGER lifecycle_write_barrier;`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	activate := func(policy lifecycle.Effective) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2,canonical_closed_before=$3 WHERE singleton`,
			policy.Generation, policy.Digest, now.Add(-time.Hour).Unix()); err != nil {
			t.Fatal(err)
		}
	}
	activate(first)
	writer := open()
	_, _, primary, census := writer.Subscription()
	if primary == "" || census == "" || primary == census {
		t.Fatalf("invalid lanes %q %q", primary, census)
	}
	const relay = "wss://relay.example.com"
	checkpoint := func(group string) model.IngestCheckpoint {
		return model.IngestCheckpoint{RelayURL: relay, Mode: model.ModeLive, FilterGroup: group, Status: model.CheckpointHealthy}
	}
	if err := legacy.UpsertIngestCheckpoint(ctx, checkpoint("default_v1")); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale Legacy cursor: %v", err)
	}
	for _, group := range []string{primary, census} {
		if err := writer.UpsertIngestCheckpoint(ctx, checkpoint(group)); err != nil {
			t.Fatal(err)
		}
	}
	assertLifecycleCount(t, pool, 2, "SELECT count(*) FROM ingest_checkpoints WHERE relay_url=$1", relay)
	coverageStart := now.Truncate(time.Second)
	if err := writer.SaveAnalyticsRelayCoverage(ctx, relay, primary, coverageStart, coverageStart.Add(time.Minute)); err != nil {
		t.Fatalf("active analytics coverage failed: %v", err)
	}
	if err := writer.SaveAnalyticsRelayCoverage(ctx, relay, census, coverageStart, coverageStart.Add(time.Minute)); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("census reported canonical coverage: %v", err)
	}
	assertLifecycleCount(t, pool, 1, `SELECT count(*) FROM analytics_relay_coverage
		WHERE relay_url=$1 AND filter_group='default_v1' AND started_at=$2 AND observed_through=$2::timestamptz+interval '1 minute'`, relay, coverageStart)
	parse := func(kind int, authored time.Time, content string) (model.Event, [][]string) {
		t.Helper()
		_, raw := lifecycleSigned(t, kind, authored, content)
		parsed := nostr.ParseAndValidate(raw, nostr.Options{})
		if !parsed.Valid() {
			t.Fatal(parsed.Err)
		}
		e := parsed.Event
		return model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind, CreatedAt: e.CreatedAt, Sig: e.Sig, Content: e.Content, RawJSON: parsed.RawJSON}, e.Tags
	}
	note, tags := parse(1, now, "a generation-bound relay note")
	if outcome, err := writer.InsertCanonicalEventWithResult(ctx, note, tags, relay, now); err != nil || !outcome.EventInserted {
		t.Fatalf("canonical result %+v: %v", outcome, err)
	}
	if err := writer.InsertEventRelayProvenance(ctx, note.ID, relay, now, note.Pubkey); err != nil {
		t.Fatal(err)
	}
	old, oldTags := parse(1, now.Add(-2*time.Hour), "expired background note")
	if _, err := writer.InsertCanonicalEventWithResult(ctx, old, oldTags, relay, now); !errors.Is(err, readmodel.ErrEventWithheld) {
		t.Fatalf("closed note: %v", err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", old.ID)
	counted, _ := parse(1244, now, "count-only event")
	if inserted, err := writer.RecordKindCensus(ctx, counted.ID, counted.Pubkey, counted.Kind, counted.CreatedAt); err != nil || !inserted {
		t.Fatalf("census receipt %t: %v", inserted, err)
	}
	olderCensus, _ := parse(1244, now.Add(-2*time.Hour), "count-only event before the kind-1 frontier")
	if inserted, err := writer.RecordKindCensus(ctx, olderCensus.ID, olderCensus.Pubkey, olderCensus.Kind, olderCensus.CreatedAt); err != nil || !inserted {
		t.Fatalf("the canonical kind-1 frontier changed independent census coverage: %t %v", inserted, err)
	}
	if inserted, err := writer.RecordKindCensus(ctx, olderCensus.ID, olderCensus.Pubkey, olderCensus.Kind, olderCensus.CreatedAt); err != nil || inserted {
		t.Fatalf("late signed census receipt duplicated an effect: %t %v", inserted, err)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.FenceContactCrawl(ctx, tx, writer.ContactCrawlBinding()) }); err != nil {
		t.Fatalf("current crawler reservation: %v", err)
	}
	author := strings.Repeat("a", 64)
	if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, 0)`, author); err != nil {
		t.Fatal(err)
	}
	claimed, err := writer.ClaimNextContactListFirstImport(ctx, time.Minute)
	if err != nil || len(claimed) != 1 || claimed[0].Pubkey != author {
		t.Fatalf("first-import claim: %+v, %v", claimed, err)
	}
	activate(next)
	reopened := open()
	_, _, samePrimary, sameCensus := reopened.Subscription()
	if samePrimary != primary || sameCensus != census {
		t.Fatal("an unchanged acquisition policy lost its resume lanes")
	}
	if err := writer.InsertEventRelayProvenance(ctx, note.ID, "wss://stale.example.com", now, note.Pubkey); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale cached provenance: %v", err)
	}
	if err := writer.UpsertIngestCheckpoint(ctx, checkpoint(primary)); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale pending cursor: %v", err)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.FenceContactCrawl(ctx, tx, writer.ContactCrawlBinding()) }); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale crawler reservation: %v", err)
	}
	if err := writer.MarkContactListCrawlFetched(ctx, claimed[0], "", 3, time.Hour); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale crawler completion: %v", err)
	}
	if err := writer.MarkContactListCrawlFailed(ctx, claimed[0], time.Hour, errors.New("old observation")); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale crawler failure: %v", err)
	}
	assertLifecycleCount(t, pool, 1, `SELECT count(*) FROM contact_list_crawl
		WHERE pubkey=$1 AND lease_token::text=$2 AND consecutive_failures=0 AND last_complete_at IS NULL`, author, claimed[0].Token)
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl SET lease_until=now() WHERE pubkey=$1`, author); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := reopened.ClaimNextContactListFirstImport(ctx, time.Minute)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Token == claimed[0].Token {
		t.Fatalf("reopened crawl claim: %+v, %v", reclaimed, err)
	}
	if err := reopened.MarkContactListCrawlFetched(ctx, claimed[0], "", 3, time.Hour); !errors.Is(err, store.ErrContactCrawlLeaseLost) {
		t.Fatalf("replaced crawler lease: %v", err)
	}
	if err := reopened.MarkContactListCrawlFetched(ctx, reclaimed[0], "", 3, time.Hour); err != nil {
		t.Fatalf("restarted crawler completion: %v", err)
	}
	assertLifecycleCount(t, pool, 1, `SELECT count(*) FROM contact_list_crawl
		WHERE pubkey=$1 AND lease_token IS NULL AND found_list=FALSE AND last_complete_at IS NOT NULL`, author)
	for _, group := range []string{samePrimary, sameCensus} {
		if cp, err := reopened.GetIngestCheckpoint(ctx, relay, model.ModeLive, group); err != nil || cp == nil {
			t.Fatalf("restart cursor %+v: %v", cp, err)
		}
	}
}
