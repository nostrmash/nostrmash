package trust_test

import (
	"strings"
	"testing"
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
		{"expired", 513, "UPDATE qualified_audience_publication SET expires_at=now()-interval '1 second'", ""},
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
			if err != nil || p.Generation != 2 || p.Reconciled != 512 {
				t.Fatalf("failed to replace %+v %v", p, err)
			}
			if (tc.dirty == 512 && p.Phase != "ready") || (tc.dirty > 512 && p.Phase != "draining") {
				t.Fatalf("unexpected replacement phase %+v", p)
			}
		})
	}
}
