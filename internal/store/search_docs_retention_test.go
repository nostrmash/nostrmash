package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

// insertSearchDoc upserts because the trg_search_document_note_sync trigger on
// events auto-creates note documents; the test overrides body and freshness.
func insertSearchDoc(t *testing.T, ctx context.Context, pool *pgxpool.Pool, entityType, entityID, body string, freshness time.Time) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO search_documents (entity_type, entity_id, body, freshness)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (entity_type, entity_id) DO UPDATE
		SET body = EXCLUDED.body, freshness = EXCLUDED.freshness
	`, entityType, entityID, body, freshness.UTC()); err != nil {
		t.Fatalf("insert search doc %s/%s: %v", entityType, entityID, err)
	}
}

func searchDocBody(t *testing.T, ctx context.Context, pool *pgxpool.Pool, entityType, entityID string) (string, bool) {
	t.Helper()
	var body string
	err := pool.QueryRow(ctx, `
		SELECT body FROM search_documents WHERE entity_type = $1 AND entity_id = $2
	`, entityType, entityID).Scan(&body)
	if err != nil {
		if strings.Contains(err.Error(), "no rows") {
			return "", false
		}
		t.Fatalf("read search doc %s/%s: %v", entityType, entityID, err)
	}
	return body, true
}

func TestGroomSearchDocuments(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	ref := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	freshnessBefore := ref.Add(-30 * 24 * time.Hour)
	oldFresh := freshnessBefore.Add(-24 * time.Hour)
	recentFresh := ref

	longBody := strings.Repeat("x", 500)

	// Source events for non-orphaned notes.
	insertEventRow(t, ctx, pool, "note_trim", 1, ref.Unix())
	insertEventRow(t, ctx, pool, "note_recent", 1, ref.Unix())
	insertEventRow(t, ctx, pool, "note_short", 1, ref.Unix())

	// Trimmed: stale note with a long body.
	insertSearchDoc(t, ctx, pool, "note", "note_trim", longBody, oldFresh)
	// Untouched: recent long body, stale short body, stale long profile body.
	insertSearchDoc(t, ctx, pool, "note", "note_recent", longBody, recentFresh)
	insertSearchDoc(t, ctx, pool, "note", "note_short", "short", oldFresh)
	insertSearchDoc(t, ctx, pool, "profile", "profile_pub", longBody, oldFresh)
	// Pruned: note document with no backing event.
	insertSearchDoc(t, ctx, pool, "note", "note_orphan", "orphan body", recentFresh)

	svc := NewPostgresStore(pool)
	trimmed, more, err := svc.TrimSearchDocumentBodies(ctx, freshnessBefore, 280, 100)
	if err != nil {
		t.Fatal(err)
	}
	if more {
		t.Fatal("a short page must end the trim pass")
	}
	pruned, _, err := svc.PruneOrphanedSearchDocuments(ctx, 100)
	if err != nil {
		t.Fatalf("groom: %v", err)
	}
	if trimmed != 1 {
		t.Fatalf("expected 1 trimmed row, got %d", trimmed)
	}
	if pruned != 1 {
		t.Fatalf("expected 1 pruned row, got %d", pruned)
	}

	if body, ok := searchDocBody(t, ctx, pool, "note", "note_trim"); !ok || len(body) != 280 {
		t.Fatalf("expected note_trim body trimmed to 280 chars, got ok=%v len=%d", ok, len(body))
	}
	if body, ok := searchDocBody(t, ctx, pool, "note", "note_recent"); !ok || len(body) != 500 {
		t.Fatalf("expected note_recent untouched, got ok=%v len=%d", ok, len(body))
	}
	if body, ok := searchDocBody(t, ctx, pool, "note", "note_short"); !ok || body != "short" {
		t.Fatalf("expected note_short untouched, got ok=%v body=%q", ok, body)
	}
	if body, ok := searchDocBody(t, ctx, pool, "profile", "profile_pub"); !ok || len(body) != 500 {
		t.Fatalf("expected profile body untouched, got ok=%v len=%d", ok, len(body))
	}
	if _, ok := searchDocBody(t, ctx, pool, "note", "note_orphan"); ok {
		t.Fatal("expected note_orphan pruned")
	}
}

// drainSearchDocsTrim runs one full trim pass and returns the rows trimmed
// and the pages it took.
func drainSearchDocsTrim(t *testing.T, ctx context.Context, svc *PostgresStore, freshnessBefore time.Time, maxBodyChars, limit int) (total int64, pages int) {
	t.Helper()
	for pages < 50 {
		trimmed, more, err := svc.TrimSearchDocumentBodies(ctx, freshnessBefore, maxBodyChars, limit)
		if err != nil {
			t.Fatal(err)
		}
		total += trimmed
		pages++
		if !more {
			return total, pages
		}
	}
	t.Fatalf("trim pass did not end after %d pages", pages)
	return 0, 0
}

func TestTrimSearchDocumentBodiesPagesThroughTheTrimIndex(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	ref := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	freshnessBefore := ref.Add(-30 * 24 * time.Hour)
	longBody := strings.Repeat("x", 500)
	// Two notes share a freshness, so the cursor must order by id as well.
	stale := map[string]time.Time{
		"note_a": freshnessBefore.Add(-5 * time.Hour),
		"note_b": freshnessBefore.Add(-4 * time.Hour),
		"note_c": freshnessBefore.Add(-4 * time.Hour),
		"note_d": freshnessBefore.Add(-3 * time.Hour),
		"note_e": freshnessBefore.Add(-2 * time.Hour),
	}
	for id, freshness := range stale {
		insertSearchDoc(t, ctx, pool, "note", id, longBody, freshness)
	}
	insertSearchDoc(t, ctx, pool, "note", "note_recent", longBody, ref)

	svc := NewPostgresStore(pool)
	cursor := func() (id, freshness string) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT last_id, last_subkey FROM retention_scan_cursor WHERE target = 'search_documents_trim'`).Scan(&id, &freshness); err != nil {
			t.Fatal(err)
		}
		return id, freshness
	}

	trimmed, more, err := svc.TrimSearchDocumentBodies(ctx, freshnessBefore, 280, 2)
	if err != nil {
		t.Fatal(err)
	}
	if trimmed != 2 || !more {
		t.Fatalf("first page: trimmed %d, more %v; want 2, true", trimmed, more)
	}
	if id, freshness := cursor(); id != "note_b" || freshness == "" {
		t.Fatalf("cursor after the first page is (%q, %q), want note_b and its freshness", id, freshness)
	}
	total, pages := drainSearchDocsTrim(t, ctx, svc, freshnessBefore, 280, 2)
	if total != 3 || pages != 2 {
		t.Fatalf("rest of the pass trimmed %d rows in %d pages, want 3 in 2", total, pages)
	}
	if id, freshness := cursor(); id != "" || freshness != "" {
		t.Fatalf("a finished pass must reset the cursor, got (%q, %q)", id, freshness)
	}
	for id := range stale {
		if body, ok := searchDocBody(t, ctx, pool, "note", id); !ok || len(body) != 280 {
			t.Fatalf("%s: expected a 280-character body, got ok=%v len=%d", id, ok, len(body))
		}
	}
	if body, _ := searchDocBody(t, ctx, pool, "note", "note_recent"); len(body) != 500 {
		t.Fatalf("recent note was trimmed to %d characters", len(body))
	}

	// A note that arrives later with an old timestamp sorts before notes
	// already trimmed. The next pass starts from the beginning and finds it.
	insertSearchDoc(t, ctx, pool, "note", "note_late", longBody, freshnessBefore.Add(-48*time.Hour))
	if total, _ := drainSearchDocsTrim(t, ctx, svc, freshnessBefore, 280, 2); total != 1 {
		t.Fatalf("late old note: trimmed %d rows, want 1", total)
	}
}

// With a trim length above the index floor, trimmed rows stay in the index.
// The cursor must step over them or the pass would never end.
func TestTrimSearchDocumentBodiesAboveTheIndexFloor(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	freshnessBefore := time.Date(2025, 12, 16, 12, 0, 0, 0, time.UTC)
	old := freshnessBefore.Add(-time.Hour)
	insertSearchDoc(t, ctx, pool, "note", "note_500", strings.Repeat("x", 500), old)
	insertSearchDoc(t, ctx, pool, "note", "note_600", strings.Repeat("x", 600), old)
	insertSearchDoc(t, ctx, pool, "note", "note_300", strings.Repeat("x", 300), old)

	svc := NewPostgresStore(pool)
	if total, pages := drainSearchDocsTrim(t, ctx, svc, freshnessBefore, 400, 1); total != 2 || pages != 4 {
		t.Fatalf("trimmed %d rows in %d pages, want 2 in 4", total, pages)
	}
	for id, want := range map[string]int{"note_500": 400, "note_600": 400, "note_300": 300} {
		if body, _ := searchDocBody(t, ctx, pool, "note", id); len(body) != want {
			t.Fatalf("%s: body has %d characters, want %d", id, len(body), want)
		}
	}
	if total, _ := drainSearchDocsTrim(t, ctx, svc, freshnessBefore, 400, 1); total != 0 {
		t.Fatalf("second pass trimmed %d rows, want 0", total)
	}
}

// The trim index holds only bodies longer than the floor, so a shorter trim
// length would silently skip bodies between the two.
func TestTrimSearchDocumentBodiesFloorMatchesTheIndex(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	svc := NewPostgresStore(pool)
	if _, _, err := svc.TrimSearchDocumentBodies(ctx, time.Now(), retention.SearchDocsTrimMinBodyChars-1, 10); err == nil {
		t.Fatal("a trim length below the index floor must be rejected")
	}
	var predicate string
	if err := pool.QueryRow(ctx, `
		SELECT pg_get_expr(indpred, indrelid) FROM pg_index
		WHERE indexrelid = 'idx_search_documents_note_trim'::regclass AND indisvalid
	`).Scan(&predicate); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("length(body) > %d", retention.SearchDocsTrimMinBodyChars); !strings.Contains(predicate, want) {
		t.Fatalf("index predicate %q does not contain %q", predicate, want)
	}
}

const searchDocsTrimIndexMigration = "000162_search_documents_note_trim_index.sql"

// Production builds the trim index concurrently before the migration runs.
// The migration must accept that index, and must refuse a build that failed
// and left an invalid index under the same name.
func TestSearchDocsTrimIndexMigrationWithAPrebuiltIndex(t *testing.T) {
	ctx := context.Background()
	before := func(name string) bool { return name < searchDocsTrimIndexMigration }
	throughTrim := func(name string) bool { return name <= searchDocsTrimIndexMigration }
	indexUsable := func(t *testing.T, pool *pgxpool.Pool) bool {
		t.Helper()
		var usable bool
		if err := pool.QueryRow(ctx, `
			SELECT indisvalid AND indisready FROM pg_index
			WHERE indexrelid = 'idx_search_documents_note_trim'::regclass
		`).Scan(&usable); err != nil {
			t.Fatal(err)
		}
		return usable
	}

	t.Run("valid", func(t *testing.T) {
		pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
		if err := dbmigrate.MigrateMatching(ctx, pool, "test", before); err != nil {
			t.Fatal(err)
		}
		// A plain build gives the same valid index. A concurrent build
		// would wait for transactions in other test schemas.
		if _, err := pool.Exec(ctx, `
			CREATE INDEX idx_search_documents_note_trim
			ON search_documents (freshness, entity_id)
			WHERE entity_type = 'note' AND length(body) > 280
		`); err != nil {
			t.Fatal(err)
		}
		// An open writer holds its table lock until it commits. The
		// migration must not queue behind it, because every later write to
		// search_documents would queue behind the migration.
		writer, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = writer.Rollback(ctx) }()
		if _, err := writer.Exec(ctx, `INSERT INTO search_documents (entity_type, entity_id, body) VALUES ('note', 'open_writer', 'x')`); err != nil {
			t.Fatal(err)
		}
		migrateCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		if err := dbmigrate.MigrateMatching(migrateCtx, pool, "test", throughTrim); err != nil {
			t.Fatalf("migration with a valid prebuilt index and an open writer: %v", err)
		}
		if !indexUsable(t, pool) {
			t.Fatal("prebuilt index is not usable after the migration")
		}
	})

	t.Run("invalid", func(t *testing.T) {
		pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
		if err := dbmigrate.MigrateMatching(ctx, pool, "test", before); err != nil {
			t.Fatal(err)
		}
		// A unique concurrent build over duplicate keys fails and leaves
		// its index behind, marked invalid. It fails during the build,
		// before the step that waits for other transactions.
		same := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		insertSearchDoc(t, ctx, pool, "profile", "dup_a", "a", same)
		insertSearchDoc(t, ctx, pool, "profile", "dup_b", "b", same)
		if _, err := pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY idx_search_documents_note_trim ON search_documents (freshness)`); err == nil {
			t.Fatal("expected the unique concurrent build to fail")
		}
		if indexUsable(t, pool) {
			t.Fatal("expected the failed build to leave an invalid index")
		}
		err := dbmigrate.MigrateMatching(ctx, pool, "test", throughTrim)
		if err == nil || !strings.Contains(err.Error(), "exists but is not valid") {
			t.Fatalf("migration must stop on an invalid index, got %v", err)
		}
	})
}

func TestDeleteProfileSearchDocumentKeepsLatestNormalizedIdentity(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	for _, profile := range []struct {
		pubkey, nip05, displayName string
		created                    int64
	}{
		{"older", "shared@example.invalid", "Older profile", 10},
		{"remaining", "  Shared@example.invalid  ", "Latest remaining profile", 20},
		{"deleted", "SHARED@EXAMPLE.INVALID", "Deleted profile", 30},
	} {
		eventID := "meta_" + profile.pubkey
		insertEventRow(t, ctx, pool, eventID, 0, profile.created)
		if _, err := pool.Exec(ctx, `
			INSERT INTO profiles_latest (pubkey, metadata_event_id, metadata_created_at, derivation_version, nip05, display_name)
			VALUES ($1, $2, $3, 1, $4, $5)
		`, profile.pubkey, eventID, profile.created, profile.nip05, profile.displayName); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `DELETE FROM profiles_latest WHERE pubkey = 'deleted'`); err != nil {
		t.Fatal(err)
	}
	if _, ok := searchDocBody(t, ctx, pool, "profile", "deleted"); ok {
		t.Fatal("deleted profile still has a search document")
	}
	body, ok := searchDocBody(t, ctx, pool, "identity", "shared@example.invalid")
	if !ok || !strings.Contains(body, "Latest remaining profile") {
		t.Fatalf("identity document did not move to the latest remaining profile: %q", body)
	}
	var indexReady bool
	if err := pool.QueryRow(ctx, `
		SELECT indisvalid AND indisready AND pg_get_expr(indexprs, indrelid) = 'lower(btrim(nip05))'
		FROM pg_index WHERE indexrelid = 'idx_profiles_latest_nip05_normalized'::regclass
		AND indrelid = 'profiles_latest'::regclass
	`).Scan(&indexReady); err != nil || !indexReady {
		t.Fatalf("normalized NIP-05 index is missing or unusable: %v", err)
	}
}
