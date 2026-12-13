package read

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

type rankedFollowersFixture struct {
	target, hub string
	first, next string
	zero, other string
	publication int64
}

func setupRankedFollowersFixture(t testing.TB) (context.Context, *Read, rankedFollowersFixture) {
	t.Helper()
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "ranked_followers"), "ranked_followers")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	f := rankedFollowersFixture{
		target: strings.Repeat("a", 64), hub: strings.Repeat("b", 64),
		first: strings.Repeat("c", 64), next: strings.Repeat("d", 64),
		zero: strings.Repeat("e", 64), other: strings.Repeat("f", 64),
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO trust_runs (derivation_name, target_version, status, finished_at)
		VALUES ('trust_scores_global', 1, 'succeeded', now()) RETURNING id
	`).Scan(&f.publication); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		SELECT a.pubkey, a.score, a.idx, $1, 'trust_scores_global', 1
		FROM unnest($2::text[], $3::double precision[]) WITH ORDINALITY AS a(pubkey, score, idx)
	`, f.publication, []string{f.hub, f.target, f.first, f.next, f.zero}, []float64{1, 0.9, 0.7, 0.7, 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ('ranked-list-fixture', $1, 100, 3, '', '', '{}')
	`, f.first); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id,
			contact_list_created_at, derivation_version)
		SELECT $1, p, 'ranked-list-fixture', 100, 1 FROM unnest($2::text[]) p
	`, f.target, []string{f.target, f.first, f.next, f.zero, f.other}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id,
			contact_list_created_at, derivation_version)
		SELECT $1, p, 'ranked-list-fixture', 100, 1 FROM (
			SELECT unnest($2::text[]) p UNION ALL
			SELECT lpad(to_hex(n), 64, '0') FROM generate_series(1, 6000) n
		) audience
	`, f.hub, []string{f.hub, f.first, f.next}); err != nil {
		t.Fatal(err)
	}
	// Include a deep unseen global tail so the hub proof must retain the
	// indexed score-prefix budget instead of scanning the score table.
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		SELECT lpad(to_hex(n), 64, '0'), 0.1, n, $1, 'trust_scores_global', 1
		FROM generate_series(7000, 13000) n
	`, f.publication); err != nil {
		t.Fatal(err)
	}
	return ctx, New(pool), f
}

func TestRankedFollowersLocalRankingAndResourceBounds(t *testing.T) {
	ctx, reader, f := setupRankedFollowersFixture(t)
	fresh := time.Now().Add(-time.Hour)
	page, err := reader.GetRankedFollowers(ctx, f.target, 4, fresh)
	if err != nil || page.Total == nil || *page.Total != 4 || page.RunID != f.publication || page.PublishedAt == nil || len(page.Items) != 4 {
		t.Fatalf("small audience page = %+v, err=%v", page, err)
	}
	order := []string{f.first, f.next, f.zero, f.other}
	for i, item := range page.Items {
		if item.Pubkey != order[i] || item.Ranked != (i < 3) || (i >= 2 && item.Score != 0) {
			t.Fatalf("unexpected item at %d: %+v", i, item)
		}
	}
	page, err = reader.GetRankedFollowers(ctx, f.hub, 2, fresh)
	if err != nil || page.Total != nil || len(page.Items) != 2 || page.Items[0].Pubkey != f.first || page.Items[1].Pubkey != f.next {
		t.Fatalf("bounded exact hub page = %+v, err=%v", page, err)
	}
	if _, err := reader.GetRankedFollowers(ctx, f.hub, 3, fresh); !errors.Is(err, readmodel.ErrRankedFollowersBudget) {
		t.Fatalf("unproven hub tail returned %v", err)
	}
	page, err = reader.GetRankedFollowers(ctx, f.target, 4, time.Now().Add(time.Hour))
	if err != nil || page.PublishedAt == nil || len(page.Items) != 0 || page.Total != nil {
		t.Fatalf("stale publication = %+v, err=%v", page, err)
	}
}

func BenchmarkRankedFollowersHub(b *testing.B) {
	ctx, reader, f := setupRankedFollowersFixture(b)
	fresh := time.Now().Add(-time.Hour)
	b.ResetTimer()
	for range b.N {
		page, err := reader.GetRankedFollowers(ctx, f.hub, 2, fresh)
		if err != nil || len(page.Items) != 2 {
			b.Fatalf("hub page = %+v, err=%v", page, err)
		}
	}
}

func TestRankedFollowersHubUsesBoundedPublishedRankPrefix(t *testing.T) {
	ctx, reader, f := setupRankedFollowersFixture(t)
	// Make the global publication much larger than the rank prefix. The
	// rank index is authoritative for the order the trust publisher writes.
	if _, err := reader.pool.Exec(ctx, `
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		SELECT lpad(to_hex(n), 64, '0'), 0.05, n, $1, 'trust_scores_global', 1
		FROM generate_series(13001, 80000) n
	`, f.publication); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.pool.Exec(ctx, "ANALYZE trust_scores_global"); err != nil {
		t.Fatal(err)
	}
	rows, err := reader.pool.Query(ctx, "EXPLAIN (COSTS OFF) "+indexedRankedFollowersSQL, f.hub, f.publication, 2, rankedFollowerGlobalProbes)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(plan, "\n")
	if !strings.Contains(text, "idx_trust_scores_global_rank") || strings.Contains(text, "Seq Scan on trust_scores_global") {
		t.Fatalf("global score prefix is not an indexed read:\n%s", text)
	}
}
