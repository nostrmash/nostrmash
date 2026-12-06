package trust

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// TestSyncGraphToRedis_RoundTrip exercises the trust graph Redis sync against a
// real Postgres and a real Redis: it seeds follower edges, syncs them into
// Redis, then reads the adjacency back and asserts it matches. It is gated on
// TEST_DATABASE_URL and TEST_REDIS_URL and skips when either is unset.
func TestSyncGraphToRedis_RoundTrip(t *testing.T) {
	ctx := context.Background()
	dbURL := dbtest.DatabaseURL(t, "trust-redis")
	redisURL := dbtest.RedisURL(t, "trust-redis")

	pool := dbtest.SetupSchemaPool(t, ctx, dbURL, "trustredis")
	if err := store.Migrate(ctx, pool, "trust-redis-test"); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json, first_seen_at, inserted_at)
		VALUES ('evt_seed', 'alice', 1, 3, 'sig', '', '{}'::jsonb, now(), now())
	`); err != nil {
		t.Fatalf("seed source event: %v", err)
	}

	// (follower, followed): the sync records adjacency as follower -> followed.
	edges := [][2]string{
		{"alice", "bob"},
		{"alice", "carol"},
		{"bob", "carol"},
	}
	for _, e := range edges {
		if _, err := pool.Exec(ctx, `
			INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
			VALUES ($1, $2, 'evt_seed', 1, 1)
		`, e[1], e[0]); err != nil {
			t.Fatalf("seed follower edge %v: %v", e, err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds (pubkey, is_active) VALUES ('alice', true)`); err != nil {
		t.Fatalf("seed trust seed: %v", err)
	}

	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	rc := redis.NewClient(opts)
	t.Cleanup(func() { _ = rc.Close() })

	prefix := fmt.Sprintf("nmtest:%d", time.Now().UnixNano())
	t.Cleanup(func() {
		iter := rc.Scan(context.Background(), 0, prefix+"*", 0).Iterator()
		var keys []string
		for key := range iter.Vals(context.Background()) {
			keys = append(keys, key)
		}
		if err := iter.Err(); err != nil {
			return
		}
		if len(keys) > 0 {
			_ = rc.Del(context.Background(), keys...).Err()
		}
	})

	rt := NewRuntimeWithRedis(pool, rc, prefix, true, false)

	const runID = int64(1)
	result, err := rt.syncGraphToRedis(ctx, runID)
	if err != nil {
		t.Fatalf("sync graph to redis: %v", err)
	}
	if result.EdgeCount != int64(len(edges)) {
		t.Fatalf("edge count = %d, want %d", result.EdgeCount, len(edges))
	}
	if result.SeedCount != 1 {
		t.Fatalf("seed count = %d, want 1", result.SeedCount)
	}

	adj, nodeSet, err := rt.loadAdjacencyFromRedis(ctx, runID, result.SnapshotRef)
	if err != nil {
		t.Fatalf("load adjacency from redis: %v", err)
	}

	aliceNeighbors := append([]string(nil), adj["alice"]...)
	sort.Strings(aliceNeighbors)
	if len(aliceNeighbors) != 2 || aliceNeighbors[0] != "bob" || aliceNeighbors[1] != "carol" {
		t.Fatalf("alice adjacency = %v, want [bob carol]", aliceNeighbors)
	}
	if got := adj["bob"]; len(got) != 1 || got[0] != "carol" {
		t.Fatalf("bob adjacency = %v, want [carol]", got)
	}
	for _, node := range []string{"alice", "bob", "carol"} {
		if _, ok := nodeSet[node]; !ok {
			t.Fatalf("node set missing %q: %v", node, nodeSet)
		}
	}

	// Every per-run key must carry a TTL: a key without an expiry is a leak
	// (the failure mode that grew the production keyspace unboundedly).
	runKeys := scanKeys(t, rc, prefix+":trust:run:*")
	if len(runKeys) == 0 {
		t.Fatal("expected per-run keys after sync")
	}
	for _, key := range runKeys {
		ttl, err := rc.TTL(ctx, key).Result()
		if err != nil {
			t.Fatalf("ttl for %s: %v", key, err)
		}
		if ttl <= 0 {
			t.Fatalf("key %s has no TTL (ttl=%v); per-run keys must always expire", key, ttl)
		}
	}

	// A subsequent successful sync must reap the previous run's keys so
	// keysets never accumulate across runs.
	const nextRunID = runID + 1
	nextResult, err := rt.syncGraphToRedis(ctx, nextRunID)
	if err != nil {
		t.Fatalf("second sync graph to redis: %v", err)
	}
	staleRunPattern := fmt.Sprintf("%s:trust:run:%d:*", prefix, runID)
	if stale := scanKeys(t, rc, staleRunPattern); len(stale) != 0 {
		t.Fatalf("expected previous run keys to be reaped after next sync, still present: %v", stale)
	}
	if _, _, err := rt.loadAdjacencyFromRedis(ctx, nextRunID, nextResult.SnapshotRef); err != nil {
		t.Fatalf("load adjacency for second run: %v", err)
	}
}

func TestLoadAdjacencyFromRedis_ReadsInChunks(t *testing.T) {
	ctx := context.Background()
	redisURL := dbtest.RedisURL(t, "trust-redis-chunks")
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	rc := redis.NewClient(opts)
	t.Cleanup(func() { _ = rc.Close() })

	prev := redisAdjacencyReadChunk
	redisAdjacencyReadChunk = 2
	t.Cleanup(func() { redisAdjacencyReadChunk = prev })

	prefix := fmt.Sprintf("nmchunk:%d", time.Now().UnixNano())
	t.Cleanup(func() {
		for _, key := range scanKeys(t, rc, prefix+"*") {
			_ = rc.Del(context.Background(), key).Err()
		}
	})

	const runID = int64(9)
	const snapshot = "chunk"
	keys := newRedisKeyspace(prefix)
	nodes := []string{"n0", "n1", "n2", "n3", "n4"}
	members := make([]any, len(nodes))
	for i, node := range nodes {
		members[i] = node
	}
	if err := rc.SAdd(ctx, keys.runNodesKey(runID, snapshot), members...).Err(); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	for i, node := range nodes {
		neighbor := fmt.Sprintf("f%d", i)
		if err := rc.SAdd(ctx, keys.runAdjKey(runID, snapshot, node), neighbor).Err(); err != nil {
			t.Fatalf("seed adj %s: %v", node, err)
		}
	}

	rt := NewRuntimeWithRedis(nil, rc, prefix, true, false)
	adj, nodeSet, err := rt.loadAdjacencyFromRedis(ctx, runID, snapshot)
	if err != nil {
		t.Fatalf("load adjacency: %v", err)
	}
	if len(adj) != len(nodes) {
		t.Fatalf("adjacency nodes = %d, want %d", len(adj), len(nodes))
	}
	for i, node := range nodes {
		got := adj[node]
		want := fmt.Sprintf("f%d", i)
		if len(got) != 1 || got[0] != want {
			t.Fatalf("adj[%s] = %v, want [%s]", node, got, want)
		}
		if _, ok := nodeSet[node]; !ok {
			t.Fatalf("node set missing %s", node)
		}
		if _, ok := nodeSet[want]; !ok {
			t.Fatalf("node set missing neighbor %s", want)
		}
	}
}

// scanKeys collects every key matching pattern via cursor-based SCAN.
func scanKeys(t *testing.T, rc *redis.Client, pattern string) []string {
	t.Helper()
	var keys []string
	iter := rc.Scan(context.Background(), 0, pattern, 0).Iterator()
	for key := range iter.Vals(context.Background()) {
		keys = append(keys, key)
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("scan %s: %v", pattern, err)
	}
	return keys
}
