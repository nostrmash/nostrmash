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
		w, err := a.ClaimContactDispatch(ctx, tier, 2, 2, maintenance, true)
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
	seed := strings.Repeat("0", 63) + "1"
	insertCrawlEvent(t, ctx, pool, "seed-list", seed, 3, "{}")
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds(pubkey,is_active) SELECT lpad(to_hex(n),64,'0'),true FROM generate_series(1,20) n;
 INSERT INTO contact_list_crawl(pubkey,hop) VALUES(repeat('e',64),1);
 INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
 VALUES(lpad('1',64,'0'),3,'','seed-list',1,1);
 INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
 VALUES(lpad('1',64,'0'),'seed-list',1,jsonb_build_array(repeat('e',64)),1);
 INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
 VALUES(repeat('e',64),lpad('1',64,'0'),'seed-list',1,1)`); err != nil {
		t.Fatal(err)
	}
	for turn := 0; turn < 6; turn++ {
		w, err := a.ClaimContactDispatch(ctx, 1, 100, 1, false, true)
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

	if _, err := pool.Exec(ctx, `UPDATE trust_seeds SET is_active=false WHERE pubkey<>lpad('1',64,'0');
 UPDATE contact_list_crawl SET next_eligible_at=now()+interval '1 hour' WHERE pubkey=lpad('1',64,'0');
 UPDATE contact_list_crawl SET next_eligible_at=now() WHERE pubkey=repeat('e',64);
 UPDATE contact_list_crawl_cursor SET next_lane=3;`); err != nil {
		t.Fatal(err)
	}
	work, err := a.ClaimContactDispatch(ctx, 1, 100, 1, false, true)
	if err != nil || work.Pubkey != strings.Repeat("e", 64) || work.Predecessor != "" {
		t.Fatalf("refresh turn did not fall back to eligible missing author: %+v %v", work, err)
	}
}

func TestContactDispatchFullFrontier(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl(pubkey,hop)
 SELECT lpad(to_hex(n),64,'0'),2 FROM generate_series(1,100000) n;
 INSERT INTO trust_graph_snapshot(pubkey,min_hops,genuine_min_hops)
 SELECT pubkey,2,2 FROM contact_list_crawl;
 INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json,first_seen_at)
 VALUES(repeat('e',64),lpad(to_hex(100000),64,'0'),3,1,'fixture','','{}',now());
 INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
 VALUES(lpad(to_hex(100000),64,'0'),repeat('e',64),1,'[]',1);
 UPDATE contact_list_crawl_cursor SET next_lane=1;
 ANALYZE contact_list_crawl;
 ANALYZE trust_graph_snapshot;`); err != nil {
		t.Fatal(err)
	}
	for _, turn := range []int{1, 5, 0} {
		if _, err := pool.Exec(ctx, "UPDATE contact_list_crawl_cursor SET next_lane=$1,dispatch_after=NULL", turn); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		work, err := a.ClaimContactDispatch(ctx, 2, 100000, 2, false, true)
		t.Logf("turn=%d elapsed=%v", turn, time.Since(start))
		if err != nil || work.Pubkey == "" || turn == 1 && work.Predecessor == "" {
			t.Fatalf("full frontier failed: %+v %v", work, err)
		}
	}
}

func TestContactDispatchRotatesFullFrontierWhenResidentsAreWaiting(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_seeds(pubkey,is_active) VALUES(repeat('a',64),true);
		INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at,last_complete_at)
		SELECT repeat(k,64),hop,now()+make_interval(days=>delay),now()-interval '2 days'
		FROM (VALUES ('a',0,5),('b',3,2),('c',3,4),('d',3,3)) AS r(k,hop,delay);
		UPDATE contact_list_crawl SET deferred_id=repeat('f',64),deferred_created_at=2,
		  deferred_expires_at=extract(epoch FROM now()+interval '1 day')::bigint WHERE pubkey=repeat('c',64);
		UPDATE contact_list_crawl SET lease_token=gen_random_uuid(),lease_until=now()+interval '1 minute'
		  WHERE pubkey=repeat('d',64);
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,genuine_min_hops)
		VALUES(repeat('e',64),3,3);
		UPDATE contact_list_crawl_cursor SET next_lane=4;
	`); err != nil {
		t.Fatal(err)
	}
	dispatch := func(tier int) ContactDispatch {
		t.Helper()
		lifecycle, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
		if err != nil {
			t.Fatal(err)
		}
		work, err := lifecycle.ClaimContactDispatch(ctx, tier, 4, 2, false, true)
		if err != nil {
			t.Fatal(err)
		}
		return work
	}
	if work := dispatch(3); work.Pubkey != "" {
		t.Fatalf("idle residents unexpectedly dispatched: %+v", work)
	}
	var lane, funded int
	if err := pool.QueryRow(ctx, "SELECT next_lane,cardinality(relay_starts) FROM contact_list_crawl_cursor").
		Scan(&lane, &funded); err != nil || lane != 5 || funded != 0 {
		t.Fatalf("idle scan didn't advance without a relay charge: lane=%d funded=%d err=%v", lane, funded, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE contact_list_crawl_cursor SET dispatch_after=NULL"); err != nil {
		t.Fatal(err)
	}
	if work := dispatch(3); work.Pubkey != strings.Repeat("e", 64) || work.Resident != 4 || work.Tier != 3 {
		t.Fatalf("new deeper author didn't enter the full frontier: %+v", work)
	}
	for _, preserved := range []string{"a", "c", "d", "e"} {
		if !crawlExists(t, ctx, pool, strings.Repeat(preserved, 64)) {
			t.Fatalf("missing protected or new resident %s", preserved)
		}
	}
	if crawlExists(t, ctx, pool, strings.Repeat("b", 64)) {
		t.Fatal("cold completed resident did not yield a place")
	}

	// A repeated complete miss can yield after cooling. A newer failure
	// on an author with an old success must retain its retry schedule.
	if _, err := pool.Exec(ctx, `
		UPDATE contact_list_crawl SET last_complete_at=NULL,last_error='no_candidate',
		  consecutive_failures=2,updated_at=now()-interval '2 days',lease_token=NULL,lease_until=NULL
		  WHERE pubkey=repeat('d',64);
		UPDATE contact_list_crawl SET last_error='partial',updated_at=now(),
		  deferred_id=NULL,deferred_created_at=NULL,deferred_expires_at=NULL
		  WHERE pubkey=repeat('c',64);
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json,first_seen_at)
		SELECT 'profile-'||k,repeat(k,64),0,1,'fixture','','{}',now() FROM (VALUES ('a'),('b')) AS keys(k);
		INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,derivation_version)
		SELECT pubkey,id,1,1 FROM events WHERE id IN ('profile-a','profile-b');
		UPDATE contact_list_crawl_cursor SET dispatch_after=NULL,next_lane=5,next_key_seed_lane=1;
	`); err != nil {
		t.Fatal(err)
	}
	if work := dispatch(4); work.Pubkey != strings.Repeat("b", 64) || work.Resident != 4 || work.Tier != 4 {
		t.Fatalf("passive author behind occupied prefix did not enter: %+v", work)
	}
	if crawlExists(t, ctx, pool, strings.Repeat("d", 64)) || !crawlExists(t, ctx, pool, strings.Repeat("c", 64)) {
		t.Fatal("rotation retained a cold miss or displaced a recent retry")
	}

	if _, err := pool.Exec(ctx, `
		UPDATE contact_list_crawl SET last_error=NULL WHERE pubkey=repeat('c',64);
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json,first_seen_at)
		SELECT 'list-'||k,repeat(k,64),3,1,'fixture','','{}',now() FROM (VALUES ('a'),('d')) AS keys(k);
		INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		SELECT pubkey,id,1,'[]',1 FROM events WHERE id IN ('list-a','list-d');
		UPDATE contact_list_crawl_cursor SET dispatch_after=NULL,next_lane=5;
	`); err != nil {
		t.Fatal(err)
	}
	if work := dispatch(4); work.Pubkey != strings.Repeat("d", 64) || work.Resident != 4 ||
		work.Tier != 4 || work.Predecessor != "list-d" || work.Lane != "bounded_refresh" {
		t.Fatalf("known list behind occupied prefix did not enter the refresh lane: %+v", work)
	}
}

func TestContactDispatchAdoptsLiveWinnerAndExpandsTwoHops(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	seed, first, second := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds(pubkey,is_active) VALUES($1,true)`, seed); err != nil {
		t.Fatal(err)
	}
	head := func(author, target, id string) {
		t.Helper()
		insertCrawlEvent(t, ctx, pool, id, author, 3, "{}")
		for _, stmt := range []string{
			`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
     VALUES($1,3,'',$2,1,1)`,
			`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
     VALUES($1,$2,1,jsonb_build_array($3::text),1)`,
			`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
     VALUES($3,$1,$2,1,1)`,
		} {
			args := []any{author, id}
			if strings.Contains(stmt, "$3") {
				args = append(args, target)
			}
			if _, err := pool.Exec(ctx, stmt, args...); err != nil {
				t.Fatal(err)
			}
		}
	}
	head(seed, first, "seed-list")
	head(first, second, "first-list")
	advance := func() ContactDispatch {
		t.Helper()
		a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
		if err != nil {
			t.Fatal(err)
		}
		w, err := a.ClaimContactDispatch(ctx, 2, 20, 2, false, true)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	w := advance()
	if w.Pubkey != first || w.Tier != 1 || w.Predecessor != "first-list" {
		t.Fatalf("first: %+v", w)
	}
	if _, err := pool.Exec(ctx, "UPDATE contact_list_crawl_cursor SET dispatch_after=NULL"); err != nil {
		t.Fatal(err)
	}
	w = advance()
	if w.Pubkey != second || w.Tier != 2 || w.Predecessor != "" {
		t.Fatalf("second: %+v", w)
	}
	var observed bool
	if err := pool.QueryRow(ctx, `SELECT bool_or(last_complete_at IS NOT NULL) FROM contact_list_crawl`).Scan(&observed); err != nil || observed {
		t.Fatal("local expansion fabricated a relay check", err)
	}
}

func TestContactDispatchFirstHopUsesCurrentSeedWinners(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	seed, removed, retained := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	insertCrawlEvent(t, ctx, pool, "current-list", seed, 3, "{}")
	statements := []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO trust_seeds(pubkey,is_active) VALUES($1,true)`, []any{seed}},
		{`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
		   VALUES($1,3,'','current-list',1,1)`, []any{seed}},
		{`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		   VALUES($1,'current-list',1,jsonb_build_array($2::text),1)`, []any{seed, retained}},
		{`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		   VALUES($2,$1,'current-list',1,1)`, []any{seed, retained}},
		{`INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at,expansion_event_id,expansion_max_hops,expansion_done)
		   VALUES($1,0,now()+interval '1 hour','current-list',1,true),
		         ($2,1,now()-interval '2 hours',NULL,0,true),
		         ($3,1,now()-interval '1 hour',NULL,0,true)`, []any{seed, removed, retained}},
		{`INSERT INTO trust_graph_snapshot(pubkey,min_hops,genuine_min_hops) VALUES($1,1,1)`, []any{removed}},
	}
	for _, step := range statements {
		if _, err := pool.Exec(ctx, step.sql, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	work, err := a.ClaimContactDispatch(ctx, 1, 100, 1, false, true)
	if err != nil || work.Pubkey != retained || work.Tier != 1 {
		t.Fatalf("claim should use the current seed edge rather than the stale snapshot: %+v %v", work, err)
	}
	reset := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl SET lease_token=NULL,lease_until=NULL;
		UPDATE contact_list_crawl_cursor SET dispatch_after=NULL,next_lane=1`); err != nil {
			t.Fatal(err)
		}
	}
	expectNoWork := func(state string) {
		t.Helper()
		reset()
		got, err := a.ClaimContactDispatch(ctx, 1, 100, 1, false, true)
		if err != nil || got.Pubkey != "" {
			t.Fatalf("%s seed should grant no first-hop work: %+v %v", state, got, err)
		}
	}
	reset()
	insertCrawlEvent(t, ctx, pool, "retained-list", retained, 3, "{}")
	if _, err := pool.Exec(ctx, `INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		VALUES($1,'retained-list',1,'[]',1)`, retained); err != nil {
		t.Fatal(err)
	}
	work, err = a.ClaimContactDispatch(ctx, 1, 100, 1, false, true)
	if err != nil || work.Pubkey != retained || work.Lane != "bounded_refresh" || work.Predecessor != "retained-list" {
		t.Fatalf("current first-hop author should remain eligible for refresh: %+v %v", work, err)
	}
	// At the same timestamp the smaller ID wins immediately, before projection.
	insertCrawlEvent(t, ctx, pool, "accepted-list", seed, 3, "{}")
	expectNoWork("accepted winner awaiting projection")
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE id='accepted-list';
		INSERT INTO event_attributes(event_id,expires_at,derivation_version) VALUES('current-list',1,1)`); err != nil {
		t.Fatal(err)
	}
	expectNoWork("expired")
	if _, err := pool.Exec(ctx, `DELETE FROM event_attributes WHERE event_id='current-list'`); err != nil {
		t.Fatal(err)
	}
	insertCrawlEvent(t, ctx, pool, "delete-list", seed, 5, "{}")
	if _, err := pool.Exec(ctx, `INSERT INTO deletion_events(event_id,deleter_pubkey,target_event_id,created_at,derivation_version)
		VALUES('delete-list',$1,'current-list',1,1)`, seed); err != nil {
		t.Fatal(err)
	}
	expectNoWork("deleted")
	if _, err := pool.Exec(ctx, `DELETE FROM deletion_events WHERE event_id='delete-list'`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE trust_seeds SET is_active=false WHERE pubkey=$1`, seed); err != nil {
		t.Fatal(err)
	}
	expectNoWork("deactivated")
}

func TestContactFundingAndDetachedPriority(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test")
	a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at) VALUES(repeat('c',64),1,now()-interval '2 days')`); err != nil {
		t.Fatal(err)
	}
	if w, err := a.ClaimContactDispatch(ctx, 2, 100, 2, false, true); err != nil || w.Pubkey != "" {
		t.Fatalf("historical hop leaked %+v %v", w, err)
	}
	w, err := a.ClaimContactDispatch(ctx, 4, 100, 2, false, true)
	if err != nil || w.Tier != 4 || w.Routes != 1 {
		t.Fatalf("passive exploration %+v %v", w, err)
	}
	if err := a.MarkContactListCrawlFailed(ctx, w.ContactListCrawlEntry, time.Hour, context.DeadlineExceeded); err != nil {
		t.Fatal(err)
	}
	var starts int
	if err := pool.QueryRow(ctx, `SELECT cardinality(relay_starts) FROM contact_list_crawl_cursor WHERE mutation_after IS NULL`).Scan(&starts); err != nil || starts != 1 {
		t.Fatalf("miss incorrectly charged %d %v", starts, err)
	}
	reserve := func() error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := ReserveContactMutation(ctx, tx, "00000000-0000-0000-0000-000000000001"); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err := reserve(); err != nil {
		t.Fatal(err)
	}
	if err := reserve(); err != ErrContactMutationHeld {
		t.Fatalf("double charge %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds(pubkey,is_active) VALUES(repeat('a',64),true);
 UPDATE contact_list_crawl_cursor SET dispatch_after=NULL,relay_starts=array_fill(now(),ARRAY[240])`); err != nil {
		t.Fatal(err)
	}
	if w, err := a.ClaimContactDispatch(ctx, 0, 100, 2, false, true); err != nil || w.Pubkey != "" {
		t.Fatal("relay window bypass", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl_cursor SET relay_starts=array_fill(now()-interval '61 minutes',ARRAY[240])`); err != nil {
		t.Fatal(err)
	}
	if w, err := a.ClaimContactDispatch(ctx, 0, 100, 2, false, true); err != nil || w.Routes != 3 {
		t.Fatal("network funding did not recover independently", err)
	}
}

func TestContactDispatchDeferredBoundary(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey,is_active) VALUES(repeat('a',64),true)`)
	a, err := NewPostgresStore(pool).OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(mutate bool) ContactDispatch {
		t.Helper()
		exec(`UPDATE contact_list_crawl_cursor SET dispatch_after=NULL; UPDATE contact_list_crawl SET next_eligible_at=now()`)
		w, err := a.ClaimContactDispatch(ctx, 0, 20, 2, false, mutate)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	w := claim(false)
	id := strings.Repeat("b", 64)
	if err := a.DeferContactChange(ctx, w, id, 100, nil); err != nil {
		t.Fatal(err)
	}
	w = claim(true)
	if w.DeferredID != id {
		t.Fatal("lost boundary")
	}
	if err := a.MarkContactListCrawlFailed(ctx, w.ContactListCrawlEntry, time.Minute, context.DeadlineExceeded); err != nil {
		t.Fatal(err)
	}
	if claim(false).Pubkey != "" {
		t.Fatal("stale retry lost funding gate")
	}
	exec(`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES('deletion',repeat('a',64),5,101,'fixture','','{}');
 INSERT INTO deletion_events(event_id,deleter_pubkey,target_event_id,created_at,derivation_version)
 VALUES('deletion',repeat('a',64),repeat('b',64),101,1)`)
	w = claim(true)
	if w.Pubkey == "" || w.DeferredID != "" {
		t.Fatal("deleted hint survived")
	}
	past := int64(102)
	if err := a.DeferContactChange(ctx, w, strings.Repeat("c", 64), 101, &past); err != nil {
		t.Fatal(err)
	}
	w = claim(false)
	if w.Pubkey == "" || w.DeferredID != "" {
		t.Fatal("expired hint survived")
	}
}

func TestMeasuredMutationPacing(t *testing.T) {
	for _, tc := range []struct {
		wal  int64
		secs int
	}{{-1, 300}, {0, 19}, {1430000, 19}, {100_190_000, 112}, {256 << 20, 300}, {512 << 20, 300}} {
		if d := contactMutationDelay(tc.wal); d != time.Duration(tc.secs)*time.Second {
			t.Fatalf("wal %d delay %v", tc.wal, d)
		}
	}
	// Check the upper bound against a mixed workload including one
	// full charge at the edge of each trailing hour.
	var used int64
	for elapsed, i := time.Duration(0), 0; elapsed < time.Hour; i++ {
		wal := []int64{1400000, 8 << 20, 180 << 20, 512 << 20, 100 << 20}[i%5]
		elapsed += contactMutationDelay(wal)
		used += min(max(wal*2, 32<<20), 512<<20)
	}
	if used > 6<<30+512<<20 {
		t.Fatalf("WAL pacing %d", used)
	}
}
