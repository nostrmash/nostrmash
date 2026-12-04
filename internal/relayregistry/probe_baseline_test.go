package relayregistry_test

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestRegistryBaselineRejectsExpiredAndStaleOwners(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "Registry baseline fencing"), "baselinefence")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	s := relayregistry.NewStore(pool)
	if err := s.EnsureRelayExists(ctx, "key", "wss://public.example"); err != nil {
		t.Fatal(err)
	}
	selected, err := s.GetRelay(ctx, "key")
	if err != nil {
		t.Fatal(err)
	}
	old, err := s.ClaimBaseline(ctx, selected, time.Minute)
	if old == "" || err != nil {
		t.Fatalf("first lease=%q, err=%v", old, err)
	}
	if contender, err := s.ClaimBaseline(ctx, selected, time.Minute); contender != "" || err != nil {
		t.Fatalf("contender lease=%q, err=%v", contender, err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE relay_probe_leases SET expires_at = clock_timestamp() - interval '1 second'
		WHERE lease_token = $1
	`, old); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond)
	expired := relayregistry.ProbeObservation{URLKey: selected.URLKey, ProbedAt: at}
	if ok, err := s.FinishBaseline(ctx, old, expired, relayregistry.ProbeStatusConnectFailed); ok || err != nil {
		t.Fatalf("expired completion ok=%v, err=%v", ok, err)
	}
	current, err := s.ClaimBaseline(ctx, selected, time.Minute)
	if current == "" || current == old || err != nil {
		t.Fatalf("reclaimed lease=%q, err=%v", current, err)
	}
	success := relayregistry.ProbeObservation{URLKey: selected.URLKey, ProbedAt: at.Add(time.Microsecond),
		ConnectOK: true, SubscribeOK: true, EOSEOK: true}
	if ok, err := s.FinishBaseline(ctx, current, success, relayregistry.ProbeStatusOK); !ok || err != nil {
		t.Fatalf("completion ok=%v, err=%v", ok, err)
	}
	if ok, err := s.FinishBaseline(ctx, old, expired, relayregistry.ProbeStatusConnectFailed); ok || err != nil {
		t.Fatalf("stale completion ok=%v, err=%v", ok, err)
	}
	if again, err := s.ClaimBaseline(ctx, selected, time.Minute); again != "" || err != nil {
		t.Fatalf("stale scheduler selected already-completed baseline: lease=%q, err=%v", again, err)
	}
	obs, err := s.ListRecentObservations(ctx, selected.URLKey, 10)
	if err != nil || len(obs) != 1 || !obs[0].ProbedAt.Equal(success.ProbedAt) || !obs[0].EOSEOK {
		t.Fatalf("unexpected observations: %+v, err=%v", obs, err)
	}
}
