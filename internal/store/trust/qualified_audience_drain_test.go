package trust_test

import (
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/store/trust"
)

func TestPublicQualificationKeepsUnchangedTargetsDuringCatchup(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed, clean, pending := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("f", 64)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	assertStatus := func(key, want string) {
		t.Helper()
		var got string
		err := pool.QueryRow(ctx, "SELECT status FROM read_qualified_follower_count($1,true)", key).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("got %s, expected %s, err %v", got, want, err)
		}
	}
	exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed)
	exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at) VALUES ($1,0,true,0,now()-interval '25 minutes')", seed)
	p, err := s.AdvancePublicQualification(ctx, "")
	if err != nil || p.Generation != 1 || p.Phase != "ready" {
		t.Fatalf("first publication %+v %v", p, err)
	}
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,1024) i")
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) VALUES($1)", pending)
	exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
	assertStatus(clean, "ready")
	assertStatus(pending, "pending")
	for i := 0; i < 2; i++ {
		p, err = s.AdvancePublicQualification(ctx, "")
		if err != nil || p.Generation != 1 || p.Phase != "ready" || p.Reconciled != 512 || p.DirtyBefore != 1025-512*i {
			t.Fatalf("slice %d %+v %v", i, p, err)
		}
		assertStatus(clean, "ready")
		assertStatus(pending, "pending")
	}
	p, err = s.AdvancePublicQualification(ctx, "")
	if err != nil || p.Generation != 2 || p.Phase != "ready" || p.Reconciled != 1 {
		t.Fatalf("new publication %+v %v", p, err)
	}
	assertStatus(pending, "ready")
}

func TestPublicQualificationCatchupFences(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dirty     int
		alter     string
		wantError string
	}{
		{"single_slice", 512, "", ""},
		{"low_headroom", 513, "UPDATE qualified_audience_publication SET expires_at=now()+interval '60 minutes'", ""},
		{"expired_ceiling", 16385, "UPDATE qualified_audience_publication SET expires_at=now()-interval '1 second'", "ceiling"},
		{"expired", 14106, "UPDATE qualified_audience_publication SET expires_at=now()-interval '1 second'", ""},
		{"missing_seal", 513, "DELETE FROM qualified_audience_count_seal", ""},
		{"invalidated", 513, "UPDATE qualified_audience_publication SET invalidated=true", ""},
		{"changed_moderation", 513, "UPDATE qualified_audience_moderation SET revision=revision+1", ""},
		{"scope", 513, "UPDATE qualified_audience_publication SET policy='unknown'", "scope"},
		{"ceiling", 16385, "", "ceiling"},
		{"wrong_pin", 513, "", "authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, s := setupTrustStore(t)
			seed := strings.Repeat("a", 64)
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := pool.Exec(ctx, q, args...); err != nil {
					t.Fatal(err)
				}
			}
			exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed)
			exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at) VALUES ($1,0,true,0,now()-interval '25 minutes')", seed)
			p, err := s.AdvancePublicQualification(ctx, "")
			if err != nil || p.Generation != 1 || p.Phase != "ready" {
				t.Fatalf("first publication %+v %v", p, err)
			}
			exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,$1::integer) i", tc.dirty)
			exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
			if tc.alter != "" {
				exec(tc.alter)
			}
			pin := ""
			if tc.name == "wrong_pin" {
				pin = "wrong"
			}
			p, err = s.AdvancePublicQualification(ctx, pin)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("accepted unsafe state %+v %v", p, err)
				}
				var count, gen int
				if err := pool.QueryRow(ctx, "SELECT generation,(SELECT count(*) FROM qualified_audience_dirty_targets) FROM qualified_audience_publication").Scan(&gen, &count); err != nil || gen != 1 || count != tc.dirty {
					t.Fatalf("changed after rejection %d %d %v", gen, count, err)
				}
				return
			}
			if tc.name == "expired" {
				if err != nil || p.Generation != 2 || p.Phase != "ready" || p.Reconciled != 0 || p.DirtyBefore != 0 {
					t.Fatalf("carried expired work into full replacement %+v %v", p, err)
				}
				return
			}
			if err != nil || p.Generation != 2 || p.Reconciled != 512 {
				t.Fatalf("failed to replace %+v %v", p, err)
			}
			if (tc.dirty == 512 && p.Phase != "ready") || (tc.dirty > 512 && p.Phase != "draining") {
				t.Fatalf("unexpected replacement phase %+v", p)
			}
		})
	}
}

func TestPublicQualificationExpiredEpochFence(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	seed, target, late := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	exec("INSERT INTO trust_seeds(pubkey) VALUES($1)", seed)
	exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at) VALUES($1,0,true,0,now()-interval '25 minutes')", seed)
	if p, e := s.AdvancePublicQualification(ctx, ""); e != nil || p.Generation != 1 || p.Phase != "ready" {
		t.Fatalf("initial %+v %v", p, e)
	}
	exec("INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('source',$1,10,3,'sig','','{}'::jsonb)", seed)
	exec("UPDATE qualified_audience_publication SET expires_at=now()-interval '1 second'")
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,14106) i")
	exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
	edge := `INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
 VALUES ($1,$2,'source',10,1)`
	exec(edge, target, seed) // missed while expired, visible only through a full rebuild
	state := func(gen int, phase string, dirty int) {
		t.Helper()
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT generation=$1 AND phase=$2 AND (SELECT count(*) FROM qualified_audience_dirty_targets)=$3
 AND (SELECT follower_count IS NULL FROM read_qualified_follower_count($4,true)) FROM qualified_audience_publication`, gen, phase, dirty, target).Scan(&ok); err != nil || !ok {
			t.Fatalf("invalid state %d %s %d: %v", gen, phase, dirty, err)
		}
	}
	exec(`CREATE FUNCTION refuse_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture failpoint'; END; $$;
 CREATE TRIGGER reject_cleanup AFTER DELETE ON qualified_audience_dirty_targets FOR EACH STATEMENT EXECUTE FUNCTION refuse_change()`)
	if _, e := s.AdvancePublicQualification(ctx, ""); e == nil || !strings.Contains(e.Error(), "fixture failpoint") {
		t.Fatalf("cleanup %v", e)
	}
	state(1, "ready", 14106)
	exec(`DROP TRIGGER reject_cleanup ON qualified_audience_dirty_targets;
 CREATE FUNCTION stall_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(2); RETURN NULL; END; $$;
 CREATE TRIGGER delay_cleanup BEFORE DELETE ON qualified_audience_dirty_targets FOR EACH STATEMENT EXECUTE FUNCTION stall_cleanup()`)
	if _, e := s.AdvancePublicQualification(ctx, ""); e == nil ||
		(!strings.Contains(e.Error(), "statement timeout") && !strings.Contains(e.Error(), "deadline exceeded")) {
		t.Fatalf("cleanup timeout %v", e)
	}
	state(1, "ready", 14106)
	exec(`DROP TRIGGER delay_cleanup ON qualified_audience_dirty_targets;
 CREATE TRIGGER reject_pin BEFORE DELETE ON qualified_audience_voters FOR EACH STATEMENT EXECUTE FUNCTION refuse_change()`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock_shared(15704,2)"); err != nil {
		t.Fatal(err)
	}
	if p, e := s.AdvancePublicQualification(ctx, ""); e != nil || p.Generation != 1 {
		t.Fatalf("fence crossed %+v %v", p, e)
	}
	state(1, "ready", 14106)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var lsn string
	if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, e := s.AdvancePublicQualification(ctx, ""); e == nil || !strings.Contains(e.Error(), "fixture failpoint") {
		t.Fatalf("pin %v", e)
	}
	elapsed := time.Since(started)
	var wal int64
	if err := pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint", lsn).Scan(&wal); err != nil {
		t.Fatal(err)
	}
	t.Logf("14106 marks through interrupted pin, elapsed=%v cluster WAL=%d", elapsed, wal)
	state(2, "preparing", 0)
	exec(edge, late, seed)
	state(2, "preparing", 1)
	exec("DROP TRIGGER reject_pin ON qualified_audience_voters")
	if p, e := s.AdvancePublicQualification(ctx, ""); e != nil || p.Generation != 2 || p.Phase != "ready" || p.Reconciled != 1 {
		t.Fatalf("resume %+v %v", p, e)
	}
	for _, key := range []string{target, late} {
		var valid bool
		if e := pool.QueryRow(ctx, `SELECT status='ready' AND generation=2 AND follower_count=1 FROM read_qualified_follower_count($1,true)`, key).Scan(&valid); e != nil || !valid {
			t.Fatalf("missed membership %v", e)
		}
	}
}

func TestPublicQualificationPinsOnlyChangedVoters(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) VALUES (repeat('a',64));
 INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at)
 VALUES (repeat('a',64),0,true,0,now()-interval '25 minutes'),
        (repeat('b',64),1,false,1,now()-interval '25 minutes'),
        (repeat('c',64),1,false,NULL,now()-interval '25 minutes')`)
	advance := func(gen int64) {
		t.Helper()
		if p, err := s.AdvancePublicQualification(ctx, ""); err != nil || p.Generation != gen || p.Phase != "ready" || p.Voters != 2 {
			t.Fatalf("generation %d got %+v %v", gen, p, err)
		}
	}
	advance(1)
	exec(`CREATE FUNCTION keep_voter() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF OLD.pubkey=repeat('a',64) THEN RAISE EXCEPTION 'rewrote stable voter'; END IF;
 RETURN OLD; END; $$;
 CREATE TRIGGER keep_seed BEFORE DELETE OR UPDATE ON qualified_audience_voters FOR EACH ROW EXECUTE FUNCTION keep_voter();
 UPDATE trust_graph_snapshot SET refreshed_at=now(),genuine_min_hops=CASE left(pubkey,1) WHEN 'a' THEN 0 WHEN 'c' THEN 1 END`)
	advance(2)
	var valid bool
	if err := pool.QueryRow(ctx, `SELECT count(*)=2 AND bool_and(pubkey IN (repeat('a',64),repeat('c',64))) FROM qualified_audience_voters`).Scan(&valid); err != nil || !valid {
		t.Fatalf("wrong pinned voters %v", err)
	}
}

func TestPublicQualificationDrainsBurstWithOngoingChurn(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	seed := strings.Repeat("a", 64)
	late := strings.Repeat("f", 64)
	exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed)
	exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at) VALUES ($1,0,true,0,now()-interval '25 minutes')", seed)
	p, err := s.AdvancePublicQualification(ctx, "")
	if err != nil || p.Generation != 1 || p.Phase != "ready" {
		t.Fatalf("first publication %+v %v", p, err)
	}
	exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,29999) i")
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) VALUES($1)", late)
	// Repeat the one-shot entrypoint. No private resume state between slices.
	for _, step := range []struct {
		change, restore, pin string
		gen                  int64
	}{
		{"", "", "wrong", 1}, {"", "", "", 2},
		{"UPDATE qualified_audience_publication SET invalidated=true", "UPDATE qualified_audience_publication SET invalidated=false", "", 1},
		{"DELETE FROM qualified_audience_count_seal", "INSERT INTO qualified_audience_count_seal(generation) VALUES(1)", "", 1},
		{"UPDATE qualified_audience_publication SET expires_at=now()", "UPDATE qualified_audience_publication SET expires_at=snapshot_at+interval '2 hours'", "", 1},
	} {
		if step.change != "" {
			exec(step.change)
		}
		if r, err := s.RepairPublicQualification(ctx, step.pin, step.gen, trust.QualificationRepairFresh); err == nil || r.Reconciled != 0 {
			t.Fatalf("unfenced repair %+v %v", r, err)
		}
		if step.restore != "" {
			exec(step.restore)
		}
	}
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }()
	if _, err := lock.Exec(ctx, "SELECT pg_advisory_xact_lock_shared(15704,1)"); err != nil {
		t.Fatal(err)
	}
	if r, err := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairFresh); err == nil || r.Reconciled != 0 {
		t.Fatalf("reported success under lock %+v %v", r, err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	pending := 30000
	for slice := 0; slice < 70; slice++ {
		exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series($1::int,$1::int+63) i", 40000+slice*64)
		pending += 64
		if pending > 512 {
			p, err = s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairFresh)
		} else {
			p, err = s.AdvancePublicQualification(ctx, "")
		}
		if err != nil || p.DirtyBefore != min(16385, pending) || p.Reconciled != min(512, pending) || p.Phase != "ready" {
			t.Fatalf("slice %d, outstanding %d: %+v %v", slice, pending, p, err)
		}
		pending -= p.Reconciled
		var status string
		if err := pool.QueryRow(ctx, "SELECT status FROM read_qualified_follower_count($1,true)", late).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			if p.Generation != 2 || status != "ready" {
				t.Fatalf("renewal %+v %s", p, status)
			}
			t.Logf("renewed after %d slices", slice+1)
			return
		}
		if p.Generation != 1 || status != "pending" {
			t.Fatalf("premature readiness %+v %s", p, status)
		}
	}
	t.Fatal("no renewal")
}

func TestExpiredPublicRepairReconcilesOversizedBacklog(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	seed, pending, missed := strings.Repeat("a", 64), strings.Repeat("0", 64), strings.Repeat("c", 64)
	exec("INSERT INTO trust_seeds(pubkey) VALUES($1)", seed)
	exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at) VALUES($1,0,true,0,now()-interval '25 minutes')", seed)
	if p, e := s.AdvancePublicQualification(ctx, ""); e != nil || p.Generation != 1 || p.Phase != "ready" {
		t.Fatalf("initial %+v %v", p, e)
	}
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(0,17000)i")
	for _, mode := range []trust.QualificationRepairMode{trust.QualificationRepairExpired, trust.QualificationRepairDraining} {
		if p, e := s.RepairPublicQualification(ctx, "", 1, mode); e == nil || p.Reconciled != 0 {
			t.Fatalf("repair crossed fresh ready state %+v %v", p, e)
		}
	}
	exec("UPDATE qualified_audience_publication SET snapshot_at=now()-interval '2 hours 25 minutes', electorate_at=now()-interval '2 hours 24 minutes', expires_at=now()-interval '25 minutes', invalidated=true; DELETE FROM qualified_audience_count_seal")
	exec("INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES('source',$1,10,3,'sig','','{}'::jsonb)", seed)
	edge := `INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
 VALUES ($1,$2,'source',10,1)`
	exec(edge, pending, seed)
	exec(edge, missed, seed)
	exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
	if p, e := s.AdvancePublicQualification(ctx, ""); e == nil || p.Generation != 1 {
		t.Fatalf("regular publication crossed ceiling %+v %v", p, e)
	}
	if p, e := s.RepairPublicQualification(ctx, "", 2, trust.QualificationRepairExpired); e == nil || p.Reconciled != 0 {
		t.Fatalf("wrong generation repaired %+v %v", p, e)
	}
	for i, want := range []int{512, 128} {
		if p, e := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairExpired); e != nil || p.Reconciled != want || p.Generation != 1 || p.Phase != "ready" {
			t.Fatalf("repair %d %+v %v", i, p, e)
		}
	}
	var safe bool
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM qualified_audience_dirty_targets)=16361
  AND (SELECT follower_count=1 FROM qualified_audience_counts WHERE pubkey=$1)
  AND (SELECT status IN ('stale','pending') AND follower_count IS NULL FROM read_qualified_follower_count($1,true))`, pending).Scan(&safe); err != nil || !safe {
		t.Fatalf("repair changed the public boundary %t %v", safe, err)
	}
	exec("UPDATE trust_graph_snapshot SET refreshed_at=(SELECT snapshot_at FROM qualified_audience_publication WHERE singleton)")
	if p, e := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairExpired); e == nil || p.Generation != 1 {
		t.Fatalf("handoff accepted an old snapshot %+v %v", p, e)
	}
	exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
	if p, e := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairExpired); e != nil || p.Generation != 2 || p.Phase != "preparing" || p.Reconciled != 0 {
		t.Fatalf("handoff %+v %v", p, e)
	}
	if p, e := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairExpired); e == nil || p.Reconciled != 0 {
		t.Fatalf("replayed grant %+v %v", p, e)
	}
	if err := pool.QueryRow(ctx, `SELECT status='pending' AND follower_count IS NULL FROM read_qualified_follower_count($1,true)`, missed).Scan(&safe); err != nil || !safe {
		t.Fatalf("handoff leaked a count %v %v", safe, err)
	}
	// A stalled ordinary publisher can leave a preparing generation above
	// the boundary. One bounded repair may reopen that path while every
	// read remains pending. Later aggregation still sees all existing edges.
	exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(100001,116385)i")
	if p, e := s.RepairPublicQualification(ctx, "", 2, trust.QualificationRepairDraining); e == nil || p.Reconciled != 0 {
		t.Fatalf("draining grant touched an unfinished build %+v %v", p, e)
	}
	if p, e := s.RepairPublicQualification(ctx, "", 2, trust.QualificationRepairBuilding); e != nil || p.Phase != "preparing" || p.Reconciled != 64 {
		t.Fatalf("unfinished build repair %+v %v", p, e)
	}
	if err := pool.QueryRow(ctx, `SELECT status='pending' AND follower_count IS NULL FROM read_qualified_follower_count($1,true)`, missed).Scan(&safe); err != nil || !safe {
		t.Fatalf("unfinished build leaked a count %v %v", safe, err)
	}
	for i := 0; i < 32; i++ {
		p, e := s.AdvancePublicQualification(ctx, "")
		if e != nil || p.Generation != 2 {
			t.Fatalf("renewal %d %+v %v", i, p, e)
		}
		if i < 31 && p.Phase != "draining" || i == 31 && p.Phase != "ready" {
			t.Fatalf("unexpected phase %d %+v", i, p)
		}
	}
	for _, key := range []string{pending, missed} {
		if err := pool.QueryRow(ctx, `SELECT status='ready' AND follower_count=1 FROM read_qualified_follower_count($1,true)`, key).Scan(&safe); err != nil || !safe {
			t.Fatalf("missing rebuilt count %t %v", safe, err)
		}
	}
}

func TestPublicQualificationDrainingRepairRechecksBoundary(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	exec := func(q string) {
		t.Helper()
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) VALUES (repeat('a',64));
	          INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at)
	          VALUES (repeat('a',64),0,true,0,now()-interval '25 minutes')`)
	if p, err := s.AdvancePublicQualification(ctx, ""); err != nil || p.Generation != 1 || p.Phase != "ready" {
		t.Fatalf("initial publication %+v %v", p, err)
	}
	exec(`INSERT INTO qualified_audience_dirty_targets(pubkey)
	          SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,16385) i`)
	if p, err := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairOver); err != nil || p.Reconciled != 64 || p.Phase != "ready" {
		t.Fatalf("over-boundary grant could not recover a ready generation %+v %v", p, err)
	}
	exec(`UPDATE qualified_audience_publication SET phase='draining', published_at=NULL;
	          INSERT INTO qualified_audience_dirty_targets(pubkey)
	          SELECT lpad(to_hex(i),64,'0') FROM generate_series(16386,16449) i`)
	if p, err := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairDraining); err == nil || p.Reconciled != 0 {
		t.Fatalf("ordinary draining grant crossed the recovery boundary %+v %v", p, err)
	}
	if p, err := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairOver); err != nil || p.Reconciled != 64 || p.Phase != "draining" {
		t.Fatalf("over-boundary grant did not stop after crossing the boundary %+v %v", p, err)
	}
	if p, err := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairOver); err == nil || p.Reconciled != 0 {
		t.Fatalf("over-boundary authority continued below the boundary %+v %v", p, err)
	}
	if p, err := s.RepairPublicQualification(ctx, "", 1, trust.QualificationRepairDraining); err != nil || p.Reconciled != 512 || p.Phase != "draining" {
		t.Fatalf("ordinary grant failed below the boundary %+v %v", p, err)
	}
}
