package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecycleServingStartupRequiresExactManifestAndWriterBarriers(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":2,"generation":1,"preset":"balanced",
		"capacity":{"postgres_bytes":320000000000,"search_bytes":10000000000,"free_reserve_bytes":100000000000}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	start := func(pin string) (context.Context, error) {
		return store.EnsureServingSchemaReady(ctx, pool, "serving-startup-test", false, policy, pin)
	}
	legacy, err := start(policy.Digest)
	if serving, ok := lifecycle.ServingFromContext(legacy); err != nil || !ok || serving.Generation != 0 {
		t.Fatalf("preview promoted on Legacy database: %+v, %v, %v", serving, ok, err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		UPDATE lifecycle_policy_state SET active_generation=1,active_digest=(SELECT digest FROM lifecycle_policy_generations WHERE generation=1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := start(""); err == nil {
		t.Fatal("startup accepted an active manifest without a deployment pin")
	}
	if _, err := start("wrong"); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("startup accepted a mismatched pin: %v", err)
	}
	if _, err := start(policy.Digest); err == nil {
		t.Fatal("startup accepted an active manifest with disabled barriers")
	}
	if _, err := pool.Exec(ctx, `DO $$ DECLARE obj regclass; BEGIN
		FOR obj IN SELECT tgrelid::regclass FROM pg_trigger t
		  WHERE tgname='lifecycle_write_barrier' AND tgfoid='require_active_lifecycle_writer()'::regprocedure
		LOOP EXECUTE format('ALTER TABLE %s ENABLE TRIGGER lifecycle_write_barrier',obj); END LOOP;
		END $$;`); err != nil {
		t.Fatal(err)
	}
	active, err := start(policy.Digest)
	if serving, ok := lifecycle.ServingFromContext(active); err != nil || !ok || serving.Generation != 1 || serving.Digest != policy.Digest {
		t.Fatalf("positive startup: %+v, %v, %v", serving, ok, err)
	}
	if err := relayintel.RepairCanonicalBatch(active, pool, 1); err != nil {
		t.Fatalf("bound canonical repair: %v", err)
	}
	var cursors int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relay_intel_work_cursor WHERE work_name IN ('tie_repair','deletion_address_backfill')`).Scan(&cursors); err != nil || cursors != 2 {
		t.Fatalf("canonical repair pages: cursors=%d err=%v", cursors, err)
	}
	db := store.NewPostgresStore(pool)
	key := strings.Repeat("a", 64)
	missing, err := db.GetProfilePublicStatsByPubkey(active, key)
	if err != nil || missing.GraphCoverage == nil || missing.GraphCoverage.Measurement != "unavailable" || missing.GraphCoverage.Continuity != "break" {
		t.Fatalf("unassessed reset graph: %+v %v", missing, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO profile_public_stats(pubkey,derivation_version,follower_count) VALUES ($1,1,7)`, key); err != nil {
		t.Fatal(err)
	}
	observed, err := db.GetProfilePublicStatsByPubkey(active, key)
	if err != nil || observed.GraphCoverage == nil || observed.GraphCoverage.Measurement != "observed_subset" ||
		observed.GraphCoverage.MeasurementGeneration != 1 || observed.GraphCoverage.Continuity != "break" || observed.FollowerCount != 7 {
		t.Fatalf("scoped public stats: %+v %v", observed, err)
	}
	if _, err := pool.Exec(ctx, `WITH boundary AS (SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date AS today)
		INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,authority_from,closed_through)
		SELECT 'early-start-fixture',today+1,'fixture',1,today+1,today FROM boundary`); err != nil {
		t.Fatal(err)
	}
	if _, err := start(policy.Digest); err == nil || !strings.Contains(err.Error(), "cutoff is still pending") {
		t.Fatalf("a future historical election admitted serving before UTC midnight: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM historical_effect_scope WHERE epoch='early-start-fixture'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.NewPostgresStore(pool).OpenLiveLifecycle(legacy); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("a Legacy process acquired newer authority: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=0,active_digest=NULL,canonical_closed_before=1000`); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.RepairCanonicalBatch(active, pool, 1); err == nil || !strings.Contains(err.Error(), "stale generation") {
		t.Fatalf("stale worker advanced canonical repair: %v", err)
	}
	if _, err := db.GetProfilePublicStatsByPubkey(active, key); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("old reader crossed authority boundary: %v", err)
	}
	if tx, err := lifecycle.BeginServingTx(active, pool); err == nil {
		_ = tx.Rollback(ctx)
		t.Fatal("old process acquired a writer after return to Legacy")
	}
	if _, err := start(policy.Digest); err != nil {
		t.Fatalf("could not restart in Legacy: %v", err)
	}
	var frontier int64
	if err := pool.QueryRow(ctx, `SELECT canonical_closed_before FROM lifecycle_policy_state`).Scan(&frontier); err != nil || frontier != 1000 {
		t.Fatalf("Legacy restart changed closed frontier: %d %v", frontier, err)
	}
}
