package trust_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

const oldTrustRebuild = `
	DELETE FROM trust_pubkeys_latest;
	INSERT INTO trust_pubkeys_latest(pubkey,min_hops,is_seed,score,rank,source_run_id,computed_at,updated_at)
	SELECT COALESCE(g.pubkey,s.pubkey),g.min_hops,COALESCE(g.is_seed,false),s.score,s.rank,
	       COALESCE(g.source_run_id,s.run_id),COALESCE(s.computed_at,g.refreshed_at),now()
	FROM trust_graph_snapshot g FULL JOIN trust_scores_global s USING(pubkey);
`

func TestTrustLatestDeltaPublishesOnlyExactChanges(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	insertTrustDeltaFixture(t, ctx, pool, 12)
	if err := s.RefreshTrustPubkeysLatest(ctx); err != nil {
		t.Fatal(err)
	}
	stable, err := s.GetTrustPubkeyLatest(ctx, "delta-2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		DELETE FROM trust_graph_snapshot WHERE pubkey='delta-12';
		DELETE FROM trust_scores_global WHERE pubkey='delta-12';
		UPDATE trust_scores_global SET score=9.125, computed_at=computed_at+interval '1 hour' WHERE pubkey='delta-1';
		UPDATE trust_graph_snapshot SET min_hops=0,is_seed=true WHERE pubkey='delta-1';
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed) VALUES('delta-new',1,false);
	`); err != nil {
		t.Fatal(err)
	}
	if err := s.RefreshTrustPubkeysLatest(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := s.GetTrustPubkeyLatest(ctx, stable.Pubkey)
	if err != nil || !after.UpdatedAt.Equal(stable.UpdatedAt) {
		t.Fatalf("stable timestamp changed: before=%v after=%v err=%v", stable.UpdatedAt, after.UpdatedAt, err)
	}
	changed, err := s.GetTrustPubkeyLatest(ctx, "delta-1")
	if err != nil || changed.Score == nil || *changed.Score != 9.125 || !changed.IsSeed || changed.MinHops == nil || *changed.MinHops != 0 ||
		changed.SourceRunID == nil || changed.ComputedAt == nil {
		t.Fatalf("changed scores, provenance or membership were not published: %+v err=%v", changed, err)
	}
	keys, err := s.GetTrustPubkeysLatest(ctx, []string{"delta-12", "delta-new"})
	if err != nil || len(keys) != 1 || keys["delta-new"].Pubkey == "" {
		t.Fatalf("key membership did not match publication: %+v err=%v", keys, err)
	}
}

func TestTrustLatestPublicationWALProbe(t *testing.T) {
	if os.Getenv("RUN_TRUST_DELTA_PROBE") != "1" {
		t.Skip("run on the disposable hosted database before other database tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "trust publication WAL"), "trust_delta_wal")
	derivationbootstrap.MustMigrate(t, ctx, pool, "trust-delta-wal")
	insertTrustDeltaFixture(t, ctx, pool, 20000)
	s := trust.New(pool)
	for trial := range 3 {
		for _, mode := range []int{0, 1, 100} {
			for _, offset := range []int{0, 1} {
				candidate := (trial+offset)%2 == 1
				if _, err := pool.Exec(ctx, "UPDATE trust_scores_global SET score=0.25, computed_at='2026-12-01 01:00Z'"); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, oldTrustRebuild); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, `
					UPDATE trust_scores_global SET score=0.3, computed_at='2026-12-01 02:00Z'
					WHERE rank%100 < $1
				`, mode); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
					t.Fatal(err)
				}
				var lsn string
				if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn); err != nil {
					t.Fatal(err)
				}
				at := time.Now()
				if candidate {
					if err := s.RefreshTrustPubkeysLatest(ctx); err != nil {
						t.Fatal(err)
					}
				} else if _, err := pool.Exec(ctx, oldTrustRebuild); err != nil {
					t.Fatal(err)
				}
				elapsed := time.Since(at)
				var wal, mismatches int64
				if err := pool.QueryRow(ctx, `
					SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint,
					       (SELECT count(*) FROM trust_pubkeys_latest t FULL JOIN trust_scores_global s USING(pubkey)
					        WHERE t.score IS DISTINCT FROM s.score OR t.computed_at IS DISTINCT FROM s.computed_at)
				`, lsn).Scan(&wal, &mismatches); err != nil || mismatches != 0 {
					t.Fatalf("publication parity mismatches=%d err=%v", mismatches, err)
				}
				t.Logf("trial=%d changed_percent=%d candidate=%v wal_bytes=%d elapsed=%v", trial, mode, candidate, wal, elapsed)
			}
		}
	}
}

func insertTrustDeltaFixture(t *testing.T, ctx context.Context, pool *pgxpool.Pool, count int) {
	t.Helper()
	var runID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO trust_runs(derivation_name,target_version,status) VALUES('fixture',1,'succeeded') RETURNING id
	`).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		WITH graph AS (
			INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,source_run_id)
			SELECT 'delta-'||i,1,false,$2 FROM generate_series(1,$1::integer) f(i)
		)
		INSERT INTO trust_scores_global(pubkey,score,rank,run_id,derivation_name,target_version,computed_at)
		SELECT 'delta-'||i,0.25,i,$2,'fixture',1,'2026-12-01 01:00Z'
		FROM generate_series(1,$1::integer) f(i)
	`, count, runID); err != nil {
		t.Fatal(err)
	}
}
