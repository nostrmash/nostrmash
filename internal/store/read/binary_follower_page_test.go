package read

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestBinaryFollowersPageDeepTimestampTie(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "binary graph"), "binary_graph_cursor")
	derivationbootstrap.MustMigrate(t, ctx, pool, "graph-shadow")
	// Every source has a distinct signer and the same authored timestamp.
	// Use a hub large enough to put the initial cursor inside the tie group.
	const size = 8192
	const older = 32
	target := fmt.Sprintf("%064x", size+1)
	if _, err := pool.Exec(ctx, `
		INSERT INTO binary_graph_control(mirror_enabled) VALUES(true);
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT lpad(to_hex(i),64,'0'),lpad(to_hex(i),64,'0'),CASE WHEN i<=8192 THEN 10 ELSE 5 END,3,'','','{}'::jsonb
		FROM generate_series(1,8224) ids(i);
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1,pubkey,id,created_at,1 FROM events
	`, target); err != nil {
		t.Fatal(err)
	}

	s := New(pool)
	pivot := fmt.Sprintf("%064x", size/2)
	cursor := &readmodel.FollowerCursor{
		ContactListCreatedAt: 10, SourceEventID: pivot, FollowerPubkey: pivot,
	}
	for i := 0; i < 4; i++ {
		legacy, legacyNext, err := s.GetFollowersByPubkeyPage(ctx, target, 64, cursor)
		if err != nil {
			t.Fatal(err)
		}
		candidate, candidateNext, err := s.getFollowersByPubkeyPage(ctx, target, 64, cursor, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(candidate) != 64 || !reflect.DeepEqual(legacyNext, candidateNext) || !reflect.DeepEqual(legacy, candidate) {
			t.Fatalf("deep tied page %d: legacy %v candidate %v", i, legacyNext, candidateNext)
		}
		cursor = legacyNext
	}
	sql, args, ok := binaryFollowersPageQuery(target, 65, cursor)
	if !ok {
		t.Fatal("binary cursor unexpectedly unsupported")
	}
	var raw []byte
	if err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+sql, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var explanation []struct{ Plan inspectedGraphPlan }
	if err := json.Unmarshal(raw, &explanation); err != nil || len(explanation) != 1 {
		t.Fatalf("decode binary page plan: %v", err)
	}
	if olderSeek := findGraphSubplan(explanation[0].Plan, "CTE older_time"); olderSeek == nil || olderSeek.Rows != 0 || !graphSubplanSkipped(olderSeek.Plans) {
		t.Fatalf("a filled timestamp page ran the older-index seek: %s", raw)
	}
	first := fmt.Sprintf("%064x", 1)
	boundary := &readmodel.FollowerCursor{ContactListCreatedAt: 10, SourceEventID: first, FollowerPubkey: first}
	legacy, legacyNext, err := s.GetFollowersByPubkeyPage(ctx, target, 64, boundary)
	if err != nil {
		t.Fatal(err)
	}
	candidate, candidateNext, err := s.getFollowersByPubkeyPage(ctx, target, 64, boundary, true)
	if err != nil || len(candidate) != older || !reflect.DeepEqual(legacyNext, candidateNext) || !reflect.DeepEqual(legacy, candidate) {
		t.Fatalf("older timestamp boundary: legacy=%d candidate=%d err=%v", len(legacy), len(candidate), err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "DELETE FROM events WHERE id=$1", pivot); err != nil {
		t.Fatal(err)
	}
	var wide, binary int
	if err := tx.QueryRow(ctx, "SELECT (SELECT count(*) FROM follower_edges),(SELECT count(*) FROM follower_edges_binary)").Scan(&wide, &binary); err != nil || wide != size+older-1 || binary != wide {
		t.Fatalf("cascade: legacy=%d binary=%d err=%v", wide, binary, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM follower_edges_binary").Scan(&binary); err != nil || binary != size+older {
		t.Fatalf("after rollback: binary=%d err=%v", binary, err)
	}
	var legacyBytes, binaryBytes, proofBytes int64
	if err := pool.QueryRow(ctx, `
		SELECT pg_total_relation_size('follower_edges'),pg_total_relation_size('follower_edges_binary'),
		       pg_total_relation_size('graph_source_proofs')`).Scan(&legacyBytes, &binaryBytes, &proofBytes); err != nil {
		t.Fatal(err)
	}
	t.Logf("8200-scale fixture bytes: legacy=%d binary=%d proofs=%d", legacyBytes, binaryBytes, proofBytes)
}

type inspectedGraphPlan struct {
	Name  string  `json:"Subplan Name"`
	Rows  float64 `json:"Actual Rows"`
	Loops float64 `json:"Actual Loops"`
	Plans []inspectedGraphPlan
}

func findGraphSubplan(node inspectedGraphPlan, name string) *inspectedGraphPlan {
	if node.Name == name {
		return &node
	}
	for _, child := range node.Plans {
		if plan := findGraphSubplan(child, name); plan != nil {
			return plan
		}
	}
	return nil
}

func graphSubplanSkipped(plans []inspectedGraphPlan) bool {
	// The Limit may run InitPlans to compute the remaining count. The
	// relation read is the child with no subplan name.
	for _, child := range plans {
		if child.Name == "" {
			return child.Loops == 0
		}
	}
	return false
}
