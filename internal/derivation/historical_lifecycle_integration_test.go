package derivation_test

import (
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestHistoricalAuthorityRetainsPendingSourceAcrossLifecycleExpiry(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "historical lifecycle composition"), "lifecycle_trial")
	derivationbootstrap.MustMigrate(t, ctx, pool, "combined-lifecycle-history")
	now := time.Now().UTC().Truncate(time.Second)
	day := now.AddDate(0, 0, -100).Truncate(24 * time.Hour)
	d := day.Format(time.DateOnly)
	if _, err := pool.Exec(ctx, `INSERT INTO historical_effect_scope
	      (epoch,first_day,filter_version,derivation_version,closed_through,authority_from,prune_sealed)
	      VALUES ('integrated-fixture',$1::date,'fixture',1,$1::date-1,$1::date,true)`, d); err != nil {
		t.Fatal(err)
	}
	// The production admission clock is deliberately real. Seed the day
	// from the mature state an operator would actually have at this age.
	if _, err := pool.Exec(ctx, `INSERT INTO historical_effect_days(day,epoch,authoritative)
		VALUES ($1::date,'integrated-fixture',true)`, d); err != nil {
		t.Fatal(err)
	}
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":1,"generation":1,"preset":"balanced",
	   "capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}}`))
	if err != nil {
		t.Fatal(err)
	}
	var custody []store.LifecycleCustodyEvidence
	for _, owner := range []string{"creator", "enforcement", "financial", "user_references"} {
		custody = append(custody, store.LifecycleCustodyEvidence{Owner: owner, Before: now, ValidUntil: now.Add(time.Hour)})
	}
	db := store.NewPostgresStore(pool)
	trial, err := db.InstallLifecycleRehearsal(ctx, nil, policy, custody)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := btcec.PrivKeyFromBytes([]byte{25})
	note := signedHistoryEventWithTags(t, key, 1, day.Add(time.Hour), day.Add(2*time.Hour), "old immutable note", [][]string{})
	census := signedHistoryEventWithTags(t, key, 1244, day.Add(2*time.Hour), day.Add(3*time.Hour), "census only", [][]string{})
	const relay = "wss://relay.fixture"
	ingest := func(path lifecycle.AcquisitionPath, id string, raw []byte, seen time.Time) store.LifecycleIntakeResult {
		t.Helper()
		r, err := trial.Ingest(ctx, store.LifecycleIntake{Path: path, RequestedID: id, RelayURL: relay, Payload: raw, SeenAt: seen})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if got := ingest(lifecycle.Background, "", note.RawJSON, note.FirstSeenAt); got.Disposition != "canonical" || !got.Inserted {
		t.Fatalf("old note admission: %+v", got)
	}
	if got := ingest(lifecycle.Background, "", census.RawJSON, census.FirstSeenAt); got.Disposition != "census" || got.Inserted {
		t.Fatalf("mature census bypassed the historical clock: %+v", got)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO historical_effects(event_key,day,kind,author,stored_at,census_at)
		VALUES (historical_exact_key($1),$3::date,1,$4,$5,NULL),
		       (historical_exact_key($2),$3::date,1244,$4,NULL,$6)`,
		note.ID, census.ID, d, note.Pubkey, note.FirstSeenAt, census.FirstSeenAt); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `SELECT historical_apply_kind($1,$2::date,'census')`, census.ID, d); err != nil {
		t.Fatal(err)
	}
	// Model a completed application job whose independent historical receipt
	// remains pending. Clear the already acknowledged fixture search mark.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status='succeeded' WHERE idempotency_key='derive_event_bundle:' || $1`, note.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM pending_meilisearch_syncs WHERE event_id=$1`, note.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := trial.ExpireKind1(ctx, now.Add(-2*time.Minute), 16); err != nil || got.Expired != 0 || got.ProtectedByReason["historical"] != 1 {
		t.Fatalf("pending historical source not held: %+v %v", got, err)
	}
	if _, err := pool.Exec(ctx, `SELECT historical_apply_kind($1,$2::date,'stored'),
		historical_apply_attributes($1,$2::date,1,'fixture','',false,false)`, note.ID, d); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT historical_seal_next()`).Scan(&state); err != nil || state != "sealed" {
		t.Fatalf("historical day did not close: %v %v", state, err)
	}
	for pass := 0; pass < 4; pass++ {
		if _, err := pool.Exec(ctx, `SELECT historical_prune_sealed($1::date,16)`, d); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := trial.ExpireKind1(ctx, now.Add(-time.Minute), 16); err != nil || got.Expired != 1 {
		t.Fatalf("eligible signed source did not expire after historical closure: %+v %v", got, err)
	}
	if got := ingest(lifecycle.Background, "", census.RawJSON, now); got.Inserted {
		t.Fatalf("late census changed the finalized day: %+v", got)
	}
	lookup := ingest(lifecycle.EventLookup, note.ID, note.RawJSON, now)
	if lookup.Inserted || len(lookup.Signed) == 0 {
		t.Fatalf("read-through recreated durable state or lost proof: %+v", lookup)
	}
	// Legacy recovery can restore canonical bytes, but finalized H effects are
	// still not eligible for replay or correction without exact authority.
	if err := db.InsertCanonicalEvent(ctx, note, nil, relay, now); err != nil {
		t.Fatal(err)
	}
	if err := derivation.NewHandlers(pool).ProjectEventAttributes(ctx, note.ID); err != nil {
		t.Fatal(err)
	}
	var canonical, kindEvents, attributeEvents, openReceipts int
	var evidenceRetired bool
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM events WHERE id=$1),
	 (SELECT coalesce(sum(event_count),0) FROM kind_activity_daily WHERE day=$2::date),
	 (SELECT coalesce(sum(event_count),0) FROM client_daily WHERE day=$2::date),
	 (SELECT count(*) FROM historical_effects WHERE day=$2::date),
	 (SELECT evidence_retired_at IS NOT NULL FROM historical_effect_days WHERE day=$2::date)`, note.ID, d).
		Scan(&canonical, &kindEvents, &attributeEvents, &openReceipts, &evidenceRetired); err != nil || canonical != 1 ||
		kindEvents != 2 || attributeEvents != 1 || openReceipts != 0 || !evidenceRetired {
		t.Fatalf("historical replay changed finalized truth: canonical %d, kind %d, attribute %d, receipts %d, retired %v: %v",
			canonical, kindEvents, attributeEvents, openReceipts, evidenceRetired, err)
	}
}
