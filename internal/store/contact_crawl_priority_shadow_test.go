package store

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestContactCrawlDiscoveryPriorityPreservesExploration(t *testing.T) {
	rank, hops := int64(1), 2
	input := []crawlPriorityCandidate{
		{},                   // oldest isolated author
		{},                   // next oldest passive author
		{Rank: &rank},        // synthetic hop alone cannot gain priority
		{GenuineHops: &hops}, // a score gap does not confer priority
		{Rank: &rank, GenuineHops: &hops, Moderated: true}, // stop enhanced priority on moderation
		{Rank: &rank, GenuineHops: &hops, Support: 1},      // genuine supported author
		{Rank: &rank, GenuineHops: &hops, Support: 2},      // genuine corroborating accounts
		{Rank: &rank, GenuineHops: &hops, Support: 8},      // abundant distinct pubkey evidence
	}
	got := compareCrawlPriority(input, 5)
	if got.Candidates != 8 || got.OldestSlots != 3 || got.PrioritySlots != 2 || got.Changed != 2 {
		t.Fatalf("unexpected 5-slot shadow %+v", got)
	}
	got = compareCrawlPriority(input, 1)
	if got.OldestSlots != 1 || got.PrioritySlots != 0 || got.Changed != 0 {
		t.Fatalf("a one-slot lane displaced exploration: %+v", got)
	}
}

func TestContactCrawlDiscoveryPriorityRequiresCompleteInputs(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "contact crawl priority"), "crawl_shadow")
	if err := Migrate(ctx, pool, "crawl-shadow"); err != nil {
		t.Fatal(err)
	}
	var runID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO trust_runs (derivation_name, target_version, status, finished_at)
		VALUES ('frontier-shadow', 1, 'succeeded', now()) RETURNING id
	`).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at) VALUES
		    ('isolated', 0, now() - interval '1 minute'),
		    ('floor-only', 1, now() - interval '50 seconds'),
		    ('genuine', 2, now() - interval '40 seconds');
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		VALUES ('floor-only', 0.6, 1, $1, 'frontier-shadow', 1),
		       ('genuine', 0.1, 2, $1, 'frontier-shadow', 1)
	`, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_graph_snapshot (pubkey, min_hops, genuine_min_hops, source_run_id)
		VALUES ('floor-only', 1, NULL, $1), ('genuine', 2, 2, $1)
	`, runID); err != nil {
		t.Fatal(err)
	}
	st := NewPostgresStore(pool)
	got, err := st.CompareContactCrawlDiscovery(ctx, 2)
	if err != nil || got.PublishedAt == nil || got.Changed != 1 || got.OldestSlots != 1 {
		t.Fatalf("fresh snapshot replaced the wrong slot: %+v %v", got, err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE trust_runs SET finished_at = $1 WHERE id = $2
	`, time.Now().Add(-4*time.Hour), runID); err != nil {
		t.Fatal(err)
	}
	got, err = st.CompareContactCrawlDiscovery(ctx, 2)
	if err != nil || got.PublishedAt != nil || got.PrioritySlots != 0 || got.Changed != 0 {
		t.Fatalf("expired publication gave a priority boost: %+v %v", got, err)
	}
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT sum(attempts) FROM contact_list_crawl`).Scan(&attempts); err != nil || attempts != 0 {
		t.Fatalf("read-only comparison modified scheduling state: %d %v", attempts, err)
	}
}
