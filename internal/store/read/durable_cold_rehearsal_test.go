package read

import (
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestDurableGraphRestartCold(t *testing.T) {
	container := os.Getenv("DURABLE_REHEARSAL_POSTGRES")
	if os.Getenv("GITHUB_ACTIONS") != "true" || container == "" {
		t.Skip("requires an isolated hosted PostgreSQL service")
	}
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "durable cold graph"), "durable_cold")
	if err := dbmigrate.Migrate(ctx, pool, "cold-graph"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO binary_graph_control(mirror_enabled) VALUES(true);
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT lpad(to_hex(i),64,'0'),lpad(to_hex(i),64,'0'),15,3,'','','{}'::jsonb
		FROM generate_series(1,100000) ids(i);
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT repeat('c',64),pubkey,id,created_at,1 FROM events;
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) follower_edges"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) follower_edges_binary"); err != nil {
		t.Fatal(err)
	}
	s := New(pool)
	target := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	pivot := fmt.Sprintf("%064x", 23000)
	cursor := &readmodel.FollowerCursor{ContactListCreatedAt: 15, SourceEventID: pivot, FollowerPubkey: pivot}
	want, wantNext, err := s.GetFollowersByPubkeyPage(ctx, target, 50, cursor)
	if err != nil || len(want) != 50 {
		t.Fatalf("warm control fixture: len=%d err=%v", len(want), err)
	}
	for pair := 0; pair < 5; pair++ {
		for arm := 0; arm < 2; arm++ {
			binaryShadow := (pair+arm)%2 == 1
			// This restarts only the Actions job's declared disposable
			// PostgreSQL container and never a configured external host.
			if output, err := exec.CommandContext(ctx, "docker", "restart", container).CombinedOutput(); err != nil {
				t.Fatalf("restart disposable postgres: %v %s", err, output)
			}
			pool.Reset()
			deadline := time.Now().Add(20 * time.Second)
			for {
				if err := pool.Ping(ctx); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("disposable PostgreSQL failed readiness")
				}
				time.Sleep(200 * time.Millisecond)
			}
			if output, err := exec.CommandContext(ctx, "sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches").CombinedOutput(); err != nil {
				t.Fatalf("evict disposable runner page cache: %v %s", err, output)
			}
			begin := time.Now()
			data, next, err := s.getFollowersByPubkeyPage(ctx, target, 50, cursor, binaryShadow)
			elapsed := time.Since(begin)
			if err != nil || !reflect.DeepEqual(next, wantNext) || !reflect.DeepEqual(data, want) {
				t.Fatalf("post-restart page differs: pair=%d binary=%v err=%v", pair, binaryShadow, err)
			}
			t.Logf("restart + Linux page cache eviction pair=%d binary=%v first_page=%v", pair, binaryShadow, elapsed)
		}
	}
}
