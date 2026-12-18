package read

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

const binaryCursorFixtureSize = 8192

func newBinaryCursorFixture(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	return seedBinaryCursorFixture(t, binaryCursorFixtureSize)
}

func seedBinaryCursorFixture(t *testing.T, size int) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "binary graph"), "binary_graph_cursor")
	derivationbootstrap.MustMigrate(t, ctx, pool, "graph-shadow")
	// Every source has a distinct signer and the same authored timestamp.
	// Use a hub large enough to put the initial cursor inside the tie group.
	target := fmt.Sprintf("%064x", size+1)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT lpad(to_hex(i),64,'0'),lpad(to_hex(i),64,'0'),10,3,'','','{}'::jsonb
		FROM generate_series(1,$1) ids(i);
	`, size); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1,pubkey,id,created_at,1 FROM events
	`, target); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO graph_source_proofs(source,event_id)
		SELECT graph_canonical_key(id),id FROM events ORDER BY id
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges_binary(followed,follower,source,contact_list_created_at,derivation_version,updated_at)
		SELECT graph_canonical_key($1),graph_canonical_key(pubkey),graph_canonical_key(id),created_at,1,now()
		FROM events ORDER BY pubkey
	`, target); err != nil {
		t.Fatal(err)
	}

	return pool, target
}

func TestBinaryFollowersPageDeepTimestampTie(t *testing.T) {
	ctx := t.Context()
	pool, target := newBinaryCursorFixture(t)
	const size = binaryCursorFixtureSize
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
	// Pair warm samples in alternating order at fixed deep cursors. This
	// measures reader latency separately from the edge or proof seeding.
	var timings [2][]time.Duration
	for i := 0; i < 100; i++ {
		pivot := fmt.Sprintf("%064x", size/2+i*25)
		cursor := &readmodel.FollowerCursor{ContactListCreatedAt: 10, SourceEventID: pivot, FollowerPubkey: pivot}
		for _, lane := range []int{i % 2, 1 - i%2} {
			started := time.Now()
			page, _, err := s.getFollowersByPubkeyPage(ctx, target, 64, cursor, lane == 1)
			timings[lane] = append(timings[lane], time.Since(started))
			if err != nil || len(page) != 64 {
				t.Fatalf("timed lane %d: size=%d err=%v", lane, len(page), err)
			}
		}
	}
	for lane, sample := range timings {
		slices.Sort(sample)
		t.Logf("directly seeded layout=%d warm deep cursor n=%d p50=%s p95=%s", lane, len(sample), sample[49], sample[94])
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
	if err := tx.QueryRow(ctx, "SELECT (SELECT count(*) FROM follower_edges),(SELECT count(*) FROM follower_edges_binary)").Scan(&wide, &binary); err != nil || wide != size-1 || binary != wide {
		t.Fatalf("cascade: legacy=%d binary=%d err=%v", wide, binary, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM follower_edges_binary").Scan(&binary); err != nil || binary != size {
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

// Age both layouts against the same fixed membership and proof population.
// This measures allocation reuse under edge churn. Signed winner and SGI
// write parity are exercised separately through the ingestion fixtures.
func TestBinaryFollowersPageAgedEdgeReuse(t *testing.T) {
	ctx := t.Context()
	pool, target := newBinaryCursorFixture(t)
	for _, table := range []string{"follower_edges", "follower_edges_binary"} {
		if _, err := pool.Exec(ctx, "ALTER TABLE "+table+" SET (autovacuum_enabled=false)"); err != nil {
			t.Fatal(err)
		}
	}
	type allocation struct{ wide, binary, proofs int64 }
	readAllocation := func() allocation {
		t.Helper()
		var a allocation
		if err := pool.QueryRow(ctx, `SELECT pg_total_relation_size('follower_edges'),
			pg_total_relation_size('follower_edges_binary'), pg_total_relation_size('graph_source_proofs')`).
			Scan(&a.wide, &a.binary, &a.proofs); err != nil {
			t.Fatal(err)
		}
		return a
	}
	initial := readAllocation()
	s := New(pool)
	const roundSize = binaryCursorFixtureSize / 4
	for round := 0; round < 8; round++ {
		low := fmt.Sprintf("%064x", round%4*roundSize+1)
		high := fmt.Sprintf("%064x", (round%4+1)*roundSize)
		for _, statement := range []string{
			`DELETE FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey BETWEEN $2 AND $3`,
			`DELETE FROM follower_edges_binary WHERE followed=graph_canonical_key($1)
				AND follower BETWEEN graph_canonical_key($2) AND graph_canonical_key($3)`,
			`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
				SELECT $1,pubkey,id,created_at,1 FROM events WHERE pubkey BETWEEN $2 AND $3 ORDER BY pubkey`,
			`INSERT INTO follower_edges_binary(followed,follower,source,contact_list_created_at,derivation_version,updated_at)
				SELECT graph_canonical_key($1),graph_canonical_key(pubkey),graph_canonical_key(id),created_at,1,now()
				FROM events WHERE pubkey BETWEEN $2 AND $3 ORDER BY pubkey`,
		} {
			if tag, err := pool.Exec(ctx, statement, target, low, high); err != nil || tag.RowsAffected() != roundSize {
				t.Fatalf("round %d edge updates: %d / %d: %v", round, tag.RowsAffected(), roundSize, err)
			}
		}
		if round%2 == 1 {
			for _, table := range []string{"follower_edges", "follower_edges_binary"} {
				if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) "+table); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("aged allocation round=%d initial=%+v current=%+v", round+1, initial, readAllocation())
		}
	}
	var latency [2][]time.Duration
	for i := 0; i < 256; i++ {
		pivot := fmt.Sprintf("%064x", 4096+i*12)
		cursor := &readmodel.FollowerCursor{ContactListCreatedAt: 10, SourceEventID: pivot, FollowerPubkey: pivot}
		var pages [2]struct {
			rows []json.RawMessage
			next *readmodel.FollowerCursor
		}
		for _, lane := range []int{i % 2, 1 - i%2} {
			started := time.Now()
			rows, next, err := s.getFollowersByPubkeyPage(ctx, target, 64, cursor, lane == 1)
			latency[lane] = append(latency[lane], time.Since(started))
			if err != nil || len(rows) != 64 || next == nil {
				t.Fatalf("aged lane %d: size=%d err=%v", lane, len(rows), err)
			}
			pages[lane].rows, pages[lane].next = rows, next
		}
		if !reflect.DeepEqual(pages[0], pages[1]) {
			t.Fatalf("aged reader and cursor disagree at pivot %s", pivot)
		}
	}
	for lane, sample := range latency {
		slices.Sort(sample)
		t.Logf("aged layout=%d warm deep cursor n=%d p50=%s p95=%s", lane, len(sample), sample[127], sample[243])
	}
}
