package trust_test

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A contact projection can acquire target locks in separate statements.
// The publisher must never wait for those locks while it owns other targets.
func TestPublicQualificationLeavesLockedRevisionsPending(t *testing.T) {
	for _, mode := range []string{"commit", "rollback", "draining", "entire_page"} {
		t.Run(mode, func(t *testing.T) {
			ctx, pool, s := setupTrustStore(t)
			seed := strings.Repeat("a", 64)
			free, busy := strings.Repeat("b", 64), strings.Repeat("c", 64)
			exec := func(query string, args ...any) {
				t.Helper()
				if _, err := pool.Exec(ctx, query, args...); err != nil {
					t.Fatal(err)
				}
			}
			exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed)
			exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops) VALUES ($1,0,true,0)", seed)
			exec("INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('contact',$1,100,3,'sig','','{}'::jsonb)", seed)
			p, err := s.AdvancePublicQualification(ctx, "")
			if err != nil || p.Phase != "ready" {
				t.Fatalf("publish %+v %v", p, err)
			}
			if mode == "draining" {
				exec("UPDATE qualified_audience_publication SET phase='draining',published_at=NULL")
			}
			exec("INSERT INTO qualified_audience_dirty_targets(pubkey) VALUES($1),($2)", free, busy)
			if mode == "entire_page" {
				exec("INSERT INTO qualified_audience_dirty_targets(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,64) i")
			}
			writer, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = writer.Rollback(ctx) }()
			addEdge := func(target string) {
				t.Helper()
				if _, err := writer.Exec(ctx, "INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version) VALUES ($1,$2,'contact',100,1)", target, seed); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "entire_page" {
				if _, err := writer.Exec(ctx, "SELECT pubkey FROM qualified_audience_dirty_targets ORDER BY pubkey LIMIT 64 FOR UPDATE"); err != nil {
					t.Fatal(err)
				}
			} else {
				addEdge(busy)
			}
			read := func(key, status string, n int64) {
				t.Helper()
				var got string
				var value *int64
				err := pool.QueryRow(ctx, "SELECT status,follower_count FROM read_qualified_follower_count($1,true)", key).Scan(&got, &value)
				if err != nil || got != status || (status == "ready" && (value == nil || *value != n)) || (status != "ready" && value != nil) {
					t.Fatalf("wanted %s/%d, got %s/%v err %v", status, n, got, value, err)
				}
			}
			sub, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			p, err = s.AdvancePublicQualification(sub, "")
			if err != nil {
				t.Fatalf("publisher waited on a dirty revision: %v", err)
			}
			wantReconciled := 1
			if mode == "entire_page" {
				wantReconciled = 0
			}
			if p.Reconciled != wantReconciled || p.Generation != 1 || (mode == "draining") != (p.Phase == "draining") {
				t.Fatalf("unexpected progress %+v", p)
			}
			read(busy, "pending", 0)
			if mode == "commit" || mode == "rollback" {
				read(free, "ready", 0)
			} else {
				read(free, "pending", 0)
			}
			expected := int64(0)
			if mode == "rollback" || mode == "entire_page" {
				if err := writer.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				addEdge(free)
				if err := writer.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				read(free, "pending", 0)
				expected = 1
			}
			read(busy, "pending", 0)
			p, err = s.AdvancePublicQualification(ctx, "")
			if err != nil || p.Phase != "ready" || p.Generation != 1 {
				t.Fatalf("retry %+v %v", p, err)
			}
			read(busy, "ready", expected)
			read(free, "ready", expected)
		})
	}
}
