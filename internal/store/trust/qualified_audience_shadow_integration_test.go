package trust_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/store/trust"
)

func TestQualificationOneShotBindsExpiryWithholdsAndDoesNotRetry(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed := strings.Repeat("a", 64)
	if _, err := pool.Exec(ctx, "INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
		VALUES ($1,0,true,0)`, seed); err != nil {
		t.Fatal(err)
	}
	assertPhase := func(generation int64, phase string) {
		t.Helper()
		var actual int64
		var state string
		if err := pool.QueryRow(ctx, "SELECT generation,phase FROM qualified_audience_publication WHERE singleton").Scan(&actual, &state); err != nil ||
			actual != generation || state != phase {
			t.Fatalf("publication=%d/%s error=%v; want %d/%s", actual, state, err, generation, phase)
		}
	}
	recorded := 0
	progress, err := s.RunQualifiedAudienceShadow(ctx, func(p trust.QualifiedAudienceProgress) error {
		recorded++
		assertPhase(p.Generation, "ready")
		var bounded bool
		if err := pool.QueryRow(ctx, `SELECT expires_at BETWEEN now() AND now()+interval '3 minutes'
			FROM qualified_audience_publication WHERE singleton`).Scan(&bounded); err != nil || !bounded {
			t.Fatalf("shadow capture expiry not bounded: %t %v", bounded, err)
		}
		return nil
	})
	if err != nil || progress.Generation != 1 || progress.Phase != "ready" || recorded != 1 {
		t.Fatalf("completed shadow result=%#v logs=%d error=%v", progress, recorded, err)
	}
	assertPhase(1, "disabled")

	stopped := errors.New("injected pressure stop")
	_, err = s.RunQualifiedAudienceShadow(ctx, func(trust.QualifiedAudienceProgress) error { return stopped })
	if !errors.Is(err, stopped) {
		t.Fatalf("hard stop not surfaced: %v", err)
	}
	assertPhase(2, "disabled")

	_, err = s.RunQualifiedAudienceShadow(ctx, func(trust.QualifiedAudienceProgress) error {
		assertPhase(3, "ready")
		var terminated bool
		if err := pool.QueryRow(ctx, `
			SELECT pg_terminate_backend(pid, 2000)
			FROM pg_locks WHERE locktype='advisory' AND classid=15704 AND objid=1 AND granted
		`).Scan(&terminated); err != nil || !terminated {
			t.Fatalf("close publisher connection: %t %v", terminated, err)
		}
		return context.Canceled
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publisher interruption not surfaced: %v", err)
	}
	assertPhase(3, "disabled")

	if _, err := pool.Exec(ctx, "UPDATE qualified_audience_publication SET phase='draining'"); err != nil {
		t.Fatal(err)
	}
	_, err = s.RunQualifiedAudienceShadow(ctx, func(trust.QualifiedAudienceProgress) error {
		t.Fatal("previous abandoned generation retried")
		return nil
	})
	if err == nil {
		t.Fatal("previous non-disabled generation did not block a new one")
	}
	assertPhase(3, "draining")

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.RunQualifiedAudienceShadow(cancelled, func(trust.QualifiedAudienceProgress) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled shadow did work: %v", err)
	}
	assertPhase(3, "draining")
}

func TestPublicQualificationHonorsScopeAndSeparatesSyntheticAdmissions(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed, floor, target := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed)
	exec(`INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
  VALUES ($1,0,true,0),($2,1,false,NULL)`, seed, floor)
	exec(`INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
    SELECT pk,pk,100,3,'sig','','{}'::jsonb FROM unnest($1::text[]) pk`, []string{seed, floor})
	exec(`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
  VALUES ($1,$2,$2,100,1),($1,$3,$3,100,1)`, target, seed, floor)
	if _, err := s.AdvancePublicQualification(ctx, "wrong"); err == nil {
		t.Fatal("mismatched authority admitted")
	}
	progress, err := s.AdvancePublicQualification(ctx, "")
	if err != nil || progress.Phase != "ready" || progress.Generation != 1 || progress.Voters != 1 {
		t.Fatalf("first public generation: %+v %v", progress, err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT follower_count FROM qualified_audience_counts WHERE pubkey=$1`, target).Scan(&count); err != nil || count != 1 {
		t.Fatalf("synthetic admission affected count: %d %v", count, err)
	}
	exec("DELETE FROM follower_edges WHERE follower_pubkey=$1", seed)
	progress, err = s.AdvancePublicQualification(ctx, "")
	if err != nil || progress.Reconciled != 1 || progress.Generation != 1 {
		t.Fatalf("repair: %+v %v", progress, err)
	}
	if err := pool.QueryRow(ctx, `SELECT follower_count FROM read_qualified_follower_count($1,true)`, target).Scan(&count); err != nil || count != 0 {
		t.Fatalf("last vote removal: %d %v", count, err)
	}
	exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", floor)
	if _, err := s.AdvancePublicQualification(ctx, ""); err == nil {
		t.Fatal("resumed with changed seeds")
	}
}
