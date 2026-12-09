package retention_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func insertEventAttributes(t *testing.T, ctx context.Context, pool *pgxpool.Pool, eventID, proxyProtocol, proxyID string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO event_attributes (event_id, proxy_protocol, proxy_id, derivation_version)
		VALUES ($1, $2, $3, 1)
	`, eventID, proxyProtocol, proxyID); err != nil {
		t.Fatalf("insert event_attributes %s: %v", eventID, err)
	}
}

func insertAuthorProjections(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string) {
	t.Helper()
	for _, q := range []string{
		`INSERT INTO profile_discovery_stats (pubkey, derivation_version) VALUES ($1, 1)`,
		`INSERT INTO profile_public_stats (pubkey, derivation_version) VALUES ($1, 1)`,
		`INSERT INTO profile_fields (pubkey, derivation_version) VALUES ($1, 1)`,
		`INSERT INTO nip05_verifications (pubkey, nip05, domain) VALUES ($1, 'x@example.com', 'example.com')`,
	} {
		if _, err := pool.Exec(ctx, q, pubkey); err != nil {
			t.Fatalf("insert author projection for %s: %v", pubkey, err)
		}
	}
}

func countAuthorProjections(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM profile_discovery_stats WHERE pubkey = $1)
		     + (SELECT count(*) FROM profile_public_stats WHERE pubkey = $1)
		     + (SELECT count(*) FROM profile_fields WHERE pubkey = $1)
		     + (SELECT count(*) FROM nip05_verifications WHERE pubkey = $1)
	`, pubkey).Scan(&n); err != nil {
		t.Fatalf("count author projections for %s: %v", pubkey, err)
	}
	return n
}

func TestLockConflict(t *testing.T) {
	deadlock := fmt.Errorf("delete events by id: %w", &pgconn.PgError{Code: "40P01"})
	if !retention.LockConflict(deadlock) {
		t.Fatal("deadlock was not a lock conflict")
	}
	timeout := &pgconn.PgError{Code: "55P03"}
	if !retention.LockConflict(timeout) {
		t.Fatal("lock_timeout was not a lock conflict")
	}
	if retention.LockConflict(&pgconn.PgError{Code: "57014"}) {
		t.Fatal("statement timeout was treated as a lock conflict")
	}
}

func TestPurgeBridgedEvents(t *testing.T) {
	ctx, pool, s := setupRetention(t)
	seen := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)

	// Author A is fully bridged: a kind-0 and two notes, all with proxy tags.
	insertEvent(t, ctx, pool, "a_meta", "A", 0, 100, seen)
	insertEventAttributes(t, ctx, pool, "a_meta", "activitypub", "https://mastodon.example/users/a")
	insertEvent(t, ctx, pool, "a_note1", "A", 1, 101, seen)
	insertEventAttributes(t, ctx, pool, "a_note1", "activitypub", "https://mastodon.example/a/1")
	insertEvent(t, ctx, pool, "a_note2", "A", 1, 102, seen)
	insertEventAttributes(t, ctx, pool, "a_note2", "", "https://mastodon.example/a/2") // proxy_id only still counts
	insertAuthorProjections(t, ctx, pool, "A")

	// Author B has one bridged note and one native note: projections stay.
	insertEvent(t, ctx, pool, "b_bridged", "B", 1, 200, seen)
	insertEventAttributes(t, ctx, pool, "b_bridged", "rss", "https://feed.example/1")
	insertEvent(t, ctx, pool, "b_native", "B", 1, 201, seen)
	insertEventAttributes(t, ctx, pool, "b_native", "", "")
	insertAuthorProjections(t, ctx, pool, "B")

	// Author C is native with no event_attributes row at all.
	insertEvent(t, ctx, pool, "c_native", "C", 1, 300, seen)
	insertAuthorProjections(t, ctx, pool, "C")

	// Batch of 3 out of 4 bridged rows: first call is a full batch.
	first, err := s.PurgeBridgedEvents(ctx, 3)
	if err != nil {
		t.Fatalf("first purge: %v", err)
	}
	if first.Deleted != 3 {
		t.Fatalf("first batch deleted %d, want 3", first.Deleted)
	}

	second, err := s.PurgeBridgedEvents(ctx, 3)
	if err != nil {
		t.Fatalf("second purge: %v", err)
	}
	if second.Deleted != 1 {
		t.Fatalf("second batch deleted %d, want 1", second.Deleted)
	}

	orphaned := append(append([]string{}, first.OrphanedAuthors...), second.OrphanedAuthors...)
	sort.Strings(orphaned)
	if len(orphaned) != 1 || orphaned[0] != "A" {
		t.Fatalf("orphaned authors = %v, want [A]", orphaned)
	}

	got := remainingEventIDs(t, ctx, pool)
	want := []string{"b_native", "c_native"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("remaining events = %v, want %v", got, want)
	}
	if n := countAuthorProjections(t, ctx, pool, "A"); n != 0 {
		t.Fatalf("author A still has %d projection rows", n)
	}
	for _, pk := range []string{"B", "C"} {
		if n := countAuthorProjections(t, ctx, pool, pk); n != 4 {
			t.Fatalf("author %s has %d projection rows, want 4", pk, n)
		}
	}

	// Drained: the idle probe finds nothing and reports no authors.
	idle, err := s.PurgeBridgedEvents(ctx, 3)
	if err != nil {
		t.Fatalf("idle purge: %v", err)
	}
	if idle.Deleted != 0 || len(idle.OrphanedAuthors) != 0 {
		t.Fatalf("idle purge = %+v, want empty", idle)
	}
}

// holdSearchDocuments locks the notes' search documents until the test ends.
// Deleting an event deletes its search document, so this blocks the purge of
// those events the way a long search-document trim did in production. One
// transaction holds every lock, so the test needs one pooled connection
// however many events it locks.
func holdSearchDocuments(t *testing.T, ctx context.Context, pool *pgxpool.Pool, eventIDs ...string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	rows, err := tx.Query(ctx, `
		SELECT entity_id FROM search_documents
		WHERE entity_type = 'note' AND entity_id = ANY($1) FOR UPDATE
	`, eventIDs)
	if err != nil {
		t.Fatalf("lock search documents: %v", err)
	}
	locked, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("lock search documents: %v", err)
	}
	if len(locked) != len(eventIDs) {
		t.Fatalf("locked %d search documents, want %d", len(locked), len(eventIDs))
	}
}

func TestPurgeBridgedEventsSkipsALockedEvent(t *testing.T) {
	ctx, pool, s := setupRetention(t)
	retention.SetBridgedPurgeLockTimeout(t, 100*time.Millisecond)
	seen := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	// The locked event sorts first, where a stuck batch used to stop.
	for i, id := range []string{"a_locked", "b_free", "c_free"} {
		insertEvent(t, ctx, pool, id, "A", 1, int64(100+i), seen)
		insertEventAttributes(t, ctx, pool, id, "activitypub", "https://mastodon.example/"+id)
	}
	holdSearchDocuments(t, ctx, pool, "a_locked")

	result, err := s.PurgeBridgedEvents(ctx, 10)
	if err != nil {
		t.Fatalf("purge with one locked event: %v", err)
	}
	if result.Deleted != 2 || result.Skipped != 1 {
		t.Fatalf("deleted %d and skipped %d, want 2 and 1", result.Deleted, result.Skipped)
	}
	if got := remainingEventIDs(t, ctx, pool); len(got) != 1 || got[0] != "a_locked" {
		t.Fatalf("remaining events = %v, want [a_locked]", got)
	}

	// Nothing else is left to delete, so the batch reports the conflict.
	if _, err := s.PurgeBridgedEvents(ctx, 10); !retention.LockConflict(err) {
		t.Fatalf("a batch that only skipped must return the lock conflict, got %v", err)
	}
}

func TestPurgeBridgedEventsStopsAtTheSkipLimit(t *testing.T) {
	ctx, pool, s := setupRetention(t)
	retention.SetBridgedPurgeLockTimeout(t, 20*time.Millisecond)
	seen := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	insertEvent(t, ctx, pool, "a_free", "A", 1, 99, seen)
	insertEventAttributes(t, ctx, pool, "a_free", "rss", "https://feed.example/a_free")
	locked := make([]string, retention.BridgedPurgeMaxSkips+2)
	for i := range locked {
		id := fmt.Sprintf("b_locked_%02d", i)
		insertEvent(t, ctx, pool, id, "A", 1, int64(100+i), seen)
		insertEventAttributes(t, ctx, pool, id, "rss", "https://feed.example/"+id)
		locked[i] = id
	}
	holdSearchDocuments(t, ctx, pool, locked...)
	insertEvent(t, ctx, pool, "c_free", "A", 1, 500, seen)
	insertEventAttributes(t, ctx, pool, "c_free", "rss", "https://feed.example/c_free")

	result, err := s.PurgeBridgedEvents(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if result.Deleted != 1 || result.Skipped != retention.BridgedPurgeMaxSkips {
		t.Fatalf("deleted %d and skipped %d, want 1 and %d", result.Deleted, result.Skipped, retention.BridgedPurgeMaxSkips)
	}
	// The batch stopped before c_free, which a later batch will take.
	if got := remainingEventIDs(t, ctx, pool); len(got) != len(locked)+1 || got[len(got)-1] != "c_free" {
		t.Fatalf("remaining events = %v", got)
	}
}
