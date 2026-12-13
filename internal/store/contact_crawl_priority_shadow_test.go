package store

import (
	"strings"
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
	got, _ := compareCrawlPriority(input, 5)
	if got.Candidates != 8 || got.OldestSlots != 3 || got.PrioritySlots != 2 || got.Changed != 2 {
		t.Fatalf("unexpected 5-slot shadow %+v", got)
	}
	got, _ = compareCrawlPriority(input, 1)
	if got.OldestSlots != 1 || got.PrioritySlots != 0 || got.Changed != 0 {
		t.Fatalf("a one-slot lane displaced exploration: %+v", got)
	}
}

func TestClaimContactCrawlReputationOnlyChangesDiscovery(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "contact crawl priority"), "crawl_priority")
	if err := Migrate(ctx, pool, "crawl-priority"); err != nil {
		t.Fatal(err)
	}
	st := NewPostgresStore(pool)
	genuine := strings.Repeat("a", 64)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	var runID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO trust_runs(derivation_name,target_version,status,finished_at)
		VALUES ('frontier-priority',1,'succeeded',now()) RETURNING id
	`).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	exec(`
		INSERT INTO trust_scores_global(pubkey,score,rank,run_id,derivation_name,target_version) VALUES
			('synthetic',0.9,1,$1,'frontier-priority',1),
			($2,0.1,2,$1,'frontier-priority',1)
	`, runID, genuine)
	exec(`
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,genuine_min_hops,source_run_id) VALUES
			('synthetic',1,NULL,$1),($2,2,2,$1)
	`, runID, genuine)
	resetQueue := func() {
		t.Helper()
		exec(`DELETE FROM contact_list_crawl; UPDATE contact_list_crawl_cursor SET next_lane=0`)
		exec(`
			INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at,last_fetched_at,last_error) VALUES
				('isolated',0,now()-interval '100 seconds',NULL,NULL),
				('passive',1,now()-interval '90 seconds',NULL,NULL),
				('synthetic',1,now()-interval '80 seconds',NULL,NULL),
				($1,2,now()-interval '70 seconds',NULL,NULL),
				('refresh-a',0,now()-interval '45 seconds',now()-interval '1 hour',NULL),
				('refresh-b',1,now()-interval '40 seconds',now()-interval '1 hour',NULL),
				('retry-a',0,now()-interval '35 seconds',NULL,'relay error'),
				('retry-b',1,now()-interval '30 seconds',NULL,'relay error')
		`, genuine)
	}
	assertClaims := func(claims []ContactListCrawlEntry, err error, discovery string) {
		t.Helper()
		if err != nil || len(claims) != 6 {
			t.Fatalf("claims = %+v/%v", claims, err)
		}
		want := []string{"isolated", discovery, "refresh-a", "refresh-b", "retry-a", "retry-b"}
		for i, claim := range claims {
			if claim.Pubkey != want[i] || claim.Token == "" {
				t.Fatalf("claim[%d] = %+v, want pubkey %q and lease", i, claim, want[i])
			}
		}
	}

	resetQueue()
	claims, err := st.ClaimContactListCrawl(ctx, 6, time.Minute)
	assertClaims(claims, err, "passive")

	resetQueue()
	claims, result, err := st.ClaimContactListCrawlWithReputation(ctx, 6, time.Minute)
	assertClaims(claims, err, genuine)
	if result.Applied != 1 || result.OldestSlots != 1 || result.Changed != 1 || result.Fallback {
		t.Fatalf("priority result = %+v, want one applied boost", result)
	}

	for _, change := range []struct{ apply, revert string }{
		{`INSERT INTO spam_accounts(pubkey) VALUES ($1)`, `DELETE FROM spam_accounts WHERE pubkey=$1`},
		{`UPDATE contact_list_crawl SET next_eligible_at=now()+interval '10 minutes' WHERE pubkey=$1`, ""},
	} {
		resetQueue()
		plan, err := st.planContactCrawlDiscovery(ctx, 2)
		if err != nil || len(plan.authors) != 1 || plan.authors[0] != genuine {
			t.Fatalf("proposal = %+v/%v", plan, err)
		}
		exec(change.apply, genuine)
		claims, err = st.claimContactListCrawl(ctx, 6, time.Minute, &plan)
		assertClaims(claims, err, "passive")
		if plan.summary.Applied != 0 {
			t.Fatalf("obsolete candidate received a boost: %+v", plan.summary)
		}
		if change.revert != "" {
			exec(change.revert, genuine)
		}
	}
	resetQueue()
	exec(`
		INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at,last_fetched_at)
		SELECT 'older-refresh-' || i,0,now()-interval '2 hours',now()-interval '1 day'
		FROM generate_series(1,16) i
	`)
	claims, result, err = st.ClaimContactListCrawlWithReputation(ctx, 6, time.Minute)
	if err != nil || len(claims) != 6 || claims[0].Pubkey != "isolated" || claims[1].Pubkey != "passive" ||
		result.Candidates != 0 || !result.Fallback || result.Applied != 0 {
		t.Fatalf("crowded due window must fall back: claims=%+v priority=%+v err=%v", claims, result, err)
	}

	resetQueue()
	exec(`UPDATE trust_runs SET finished_at=now()-interval '4 hours' WHERE id=$1`, runID)
	claims, result, err = st.ClaimContactListCrawlWithReputation(ctx, 6, time.Minute)
	assertClaims(claims, err, "passive")
	if result.PublishedAt != nil || result.Applied != 0 {
		t.Fatalf("expired publication affected claims: %+v", result)
	}

	resetQueue()
	exec(`ALTER TABLE trust_scores_global RENAME TO unavailable_trust_scores_global`)
	claims, result, err = st.ClaimContactListCrawlWithReputation(ctx, 6, time.Minute)
	assertClaims(claims, err, "passive")
	if !result.Fallback || result.Applied != 0 {
		t.Fatalf("unavailable priority read did not fall back: %+v", result)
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
