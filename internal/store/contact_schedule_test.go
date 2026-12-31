package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestContactDispatchFencesRestartsAndPrioritizesInactiveProfiles(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey,is_active) VALUES(repeat('a',64),true),(repeat('b',64),false);
 INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at) VALUES(repeat('c',64),2,now()-interval '2 days');
 INSERT INTO trust_graph_snapshot(pubkey,min_hops,genuine_min_hops) VALUES(repeat('c',64),2,2)`)
	claim := func(tier int, maintenance bool) ContactDispatch {
		t.Helper()
		a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
		if err != nil {
			t.Fatal(err)
		}
		w, err := a.ClaimContactDispatch(ctx, tier, 2, 2, maintenance)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	seed := claim(2, false)
	if seed.Pubkey != strings.Repeat("a", 64) || seed.Tier != 0 || seed.Lane != "first_import" {
		t.Fatalf("seed %+v", seed)
	}
	if got := claim(2, false); got.Pubkey != "" {
		t.Fatal("restart double charge")
	}
	a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.MarkContactListCrawlFailed(ctx, seed.ContactListCrawlEntry, time.Hour, context.DeadlineExceeded); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE contact_list_crawl_cursor SET dispatch_after=NULL")
	if got := claim(2, true); got.Pubkey != "" {
		t.Fatal("unfunded discovery")
	}
	if got := claim(2, false); got.Tier != 2 || got.Pubkey != strings.Repeat("c", 64) {
		t.Fatalf("background %+v", got)
	}
	exec(`UPDATE contact_list_crawl_cursor SET dispatch_after=NULL;
 UPDATE trust_seeds SET is_active=NOT is_active`)
	if got := claim(0, true); got.Pubkey != strings.Repeat("b", 64) {
		t.Fatalf("reactivation at capacity %+v", got)
	}
}

func TestContactDispatchBackgroundTurnUnderSeedStorm(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds(pubkey,is_active) SELECT lpad(to_hex(n),64,'0'),true FROM generate_series(1,20) n;
 INSERT INTO contact_list_crawl(pubkey,hop) VALUES(repeat('e',64),1)`); err != nil {
		t.Fatal(err)
	}
	for turn := 0; turn < 6; turn++ {
		w, err := a.ClaimContactDispatch(ctx, 1, 100, 1, false)
		if err != nil {
			t.Fatal(err)
		}
		if w.Pubkey == "" || (turn == 5) != (w.Pubkey == strings.Repeat("e", 64)) {
			t.Fatalf("turn %d: %+v", turn, w)
		}
		if err := a.MarkContactListCrawlFailed(ctx, w.ContactListCrawlEntry, time.Hour, context.DeadlineExceeded); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "UPDATE contact_list_crawl_cursor SET dispatch_after=NULL"); err != nil {
			t.Fatal(err)
		}
	}
}
