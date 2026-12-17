package meili

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	ms "github.com/meilisearch/meilisearch-go"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/read"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// Only installed in the disposable fixture. Its columns match both current
// readers; updated_at remains an internal materialization clock.
const relaySearchView = `
CREATE VIEW search_documents_live AS
SELECT entity_type,entity_id,title,body,aliases,identity_tokens,freshness,popularity,trust_score,search_tsv
FROM search_documents WHERE entity_type <> 'relay'
UNION ALL
SELECT 'relay',relay_url,relay_url,'',ARRAY[relay_url],ARRAY[]::text[],
       max(updated_at),count(*)::float8,NULL::float8,
       to_tsvector('simple',relay_url || ' ' || relay_url || ' ')
FROM ingest_checkpoints WHERE btrim(relay_url) <> ''
GROUP BY relay_url
`

func TestRelaySearchProjectionRehearsal(t *testing.T) {
	if os.Getenv("REHEARSAL_POSTGRES") == "" {
		t.Skip("run the paired hosted relay-search rehearsal")
	}
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "relay search projection"), "relaysearch")
	if err := store.Migrate(ctx, pool, "relay-search-review"); err != nil {
		t.Fatal(err)
	}
	run := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	run(relaySearchView)
	run(`
		INSERT INTO search_documents(entity_type,entity_id,title,freshness,popularity)
		VALUES ('hashtag','relay','relay','2026-10-01',90), ('identity','relay@local','relay identity','2026-10-01',7),
		       ('profile','relay profile','relay profile','2026-10-01',3),
		       ('note','relay note','relay note','2026-10-01',2)
	`)
	s := store.NewPostgresStore(pool)
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	checkpoint := func(relay int, group string, at time.Time, reconnect int) {
		t.Helper()
		cp := model.IngestCheckpoint{
			RelayURL: fmt.Sprintf("wss://relay-%d.test", relay), Mode: "live", FilterGroup: group,
			UpdatedAt: at, ReconnectCount: reconnect, Status: "healthy",
		}
		if err := s.UpsertIngestCheckpoint(ctx, cp); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 9; i++ {
		checkpoint(i, "configured", at, 0)
		checkpoint(i, "another-group", at, 0)
	}
	r := read.New(pool)
	stream := func(relation string) []SearchDocument {
		t.Helper()
		var result []SearchDocument
		err := withSyncDB(ctx, pool, func(conn *pgxpool.Conn) error {
			return streamSearchDocumentsFrom(ctx, conn, 2, relation, func(batch []SearchDocument) error {
				result = append(result, batch...)
				return nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	checkParity := func() {
		t.Helper()
		for _, query := range []string{"relay", "wss://relay-1", "relay@local", "missing"} {
			for _, limit := range []int{2, 20, 100} {
				control, err := r.SearchDocuments(ctx, query, limit)
				if err != nil {
					t.Fatal(err)
				}
				trial, err := r.SearchDocumentsFromCheckpoints(ctx, query, limit)
				if err != nil || !reflect.DeepEqual(control, trial) {
					t.Fatalf("mixed ranking mismatch query=%q limit=%d: %v\ncontrol=%+v\ntrial=%+v", query, limit, err, control, trial)
				}
			}
		}
		if left, right := stream("search_documents"), stream("search_documents_live"); !reflect.DeepEqual(left, right) {
			t.Fatalf("relay rebuild keyset row mismatch: %v != %v", left, right)
		}
	}
	checkParity()
	checkpoint(1, "another-group", at.Add(time.Hour), 1)
	checkParity()
	run(`DELETE FROM ingest_checkpoints WHERE relay_url='wss://relay-1.test' AND filter_group='another-group'`)
	checkParity()
	run(`DELETE FROM ingest_checkpoints WHERE relay_url='wss://relay-9.test'`)
	checkParity()

	client, err := NewClient(Config{Enabled: true, URL: dbtest.MeiliURL(t, "relay search projection"), MasterKey: dbtest.MeiliMasterKey()})
	if err != nil {
		t.Fatal(err)
	}
	specs := meiliIndexSpecs()
	var settings ms.Settings
	for _, spec := range specs {
		if spec.UID == IndexDocuments {
			settings = spec.Settings
		}
	}
	type rebuildHit struct {
		search any
		total  int64
	}
	rebuild := func(relation, name string) rebuildHit {
		t.Helper()
		uid := fmt.Sprintf("relay_%s_%d", name, time.Now().UnixNano())
		index := client.service.Index(uid)
		spec := indexSpec{UID: uid, PrimaryKey: "id", Settings: settings}
		if err := client.ensureIndex(ctx, spec); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			task, err := client.service.DeleteIndex(cleanupCtx, uid)
			if err == nil {
				err = client.waitForTask(cleanupCtx, task.TaskUID)
			}
			if err != nil {
				t.Error(err)
			}
		})
		docs, _ := splitMeiliDocuments(stream(relation))
		for i := range docs {
			trimSearchDocument(&docs[i])
		}
		for batch := range slices.Chunk(docs, 2) {
			task, err := index.UpdateDocuments(ctx, batch, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.waitForTask(ctx, task.TaskUID); err != nil {
				t.Fatal(err)
			}
		}
		hits, err := index.Search(ctx, "relay", &ms.SearchRequest{Limit: 20})
		if err != nil {
			t.Fatal(err)
		}
		stats, err := index.GetStats(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		return rebuildHit{search: hits.Hits, total: stats.NumberOfDocuments}
	}
	if left, right := rebuild("search_documents", "control"), rebuild("search_documents_live", "candidate"); left.total < 8 || !reflect.DeepEqual(left, right) {
		t.Fatalf("Meilisearch rebuild results differ: control=%+v candidate=%+v", left, right)
	}

	// The production fallback reads about 27k SQL documents at the current
	// epoch. Populate comparable mixed rows after the exact engine rebuild test.
	run(`
		INSERT INTO search_documents(entity_type,entity_id,title,body,freshness,popularity)
		SELECT (ARRAY['note','profile','identity','hashtag'])[i%4+1],
		       'cohort-'||i,
		       CASE WHEN i%97=0 THEN 'relay benchmark '||i ELSE md5(i::text) END,
		       repeat(md5(i::text),4), '2026-10-01'::timestamptz, i
		FROM generate_series(1,27000) i
	`)
	run(`ANALYZE search_documents`)
	mixedControl, err := r.SearchDocuments(ctx, "relay", 100)
	if err != nil {
		t.Fatal(err)
	}
	mixedCandidate, err := r.SearchDocumentsFromCheckpoints(ctx, "relay", 100)
	if err != nil || len(mixedControl) != 100 || !reflect.DeepEqual(mixedControl, mixedCandidate) {
		t.Fatalf("populated fallback ranking differs: rows=%d candidate=%d error=%v", len(mixedControl), len(mixedCandidate), err)
	}

	// Readers for both definitions run alongside the same checkpoint writes.
	// Compare write and WAL deltas using one transaction per measurement.
	plan := []struct {
		name, triggerState, relation string
	}{
		{"control", "ENABLE", "search_documents"},
		{"candidate", "DISABLE", "search_documents_live"},
		{"candidate", "DISABLE", "search_documents_live"},
		{"control", "ENABLE", "search_documents"},
	}
	for _, pass := range plan {
		run("ALTER TABLE ingest_checkpoints " + pass.triggerState + " TRIGGER trg_search_document_relay_upsert")
		run("ALTER TABLE ingest_checkpoints " + pass.triggerState + " TRIGGER trg_search_document_relay_delete")
		var before string
		if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&before); err != nil {
			t.Fatal(err)
		}
		cpuBefore := relayFixtureCPU(t)
		started := time.Now()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var enabled bool
		var initialUpdates int
		// Stats can include pending activity on a reused backend. Measure
		// the delta and independently check the durable row-version witness.
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE tgenabled='O')=2,
			       pg_stat_get_xact_tuples_updated('search_documents'::regclass)
			FROM pg_trigger WHERE tgrelid='ingest_checkpoints'::regclass
			  AND tgname IN ('trg_search_document_relay_upsert','trg_search_document_relay_delete')
		`).Scan(&enabled, &initialUpdates); err != nil || enabled != (pass.name == "control") {
			_ = tx.Rollback(ctx)
			t.Fatalf("trigger state for %s: enabled=%t err=%v", pass.name, enabled, err)
		}
		writes, reads := make([]int64, 0, 900), make([]int64, 0, 30)
		for index := range 900 {
			start := time.Now()
			if _, err = tx.Exec(ctx, `UPDATE ingest_checkpoints SET since=$1,updated_at=$2
				WHERE relay_url=$3 AND mode='live' AND filter_group='configured'`, index,
				at.Add(time.Duration(index)*time.Second), fmt.Sprintf("wss://relay-%d.test", index%8+1)); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatal(err)
			}
			writes = append(writes, time.Since(start).Microseconds())
			if index%30 != 0 {
				continue
			}
			start = time.Now()
			if pass.relation == "search_documents" {
				_, err = r.SearchDocuments(ctx, "relay", 20)
			} else {
				_, err = r.SearchDocumentsFromCheckpoints(ctx, "relay", 20)
			}
			if err != nil {
				_ = tx.Rollback(ctx)
				t.Fatal(err)
			}
			reads = append(reads, time.Since(start).Microseconds())
		}
		var updates, changedRows int
		if err = tx.QueryRow(ctx, `
			SELECT pg_stat_get_xact_tuples_updated('search_documents'::regclass),
			       count(*) FILTER (WHERE xmin::text::bigint=(pg_current_xact_id()::text::bigint % 4294967296))
			FROM search_documents WHERE entity_type='relay'
		`).Scan(&updates, &changedRows); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var wal int64
		if err := pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint", before).Scan(&wal); err != nil {
			t.Fatal(err)
		}
		updates -= initialUpdates
		if (pass.name == "control" && (updates != 900 || changedRows != 8)) ||
			(pass.name == "candidate" && (updates != 0 || changedRows != 0)) {
			t.Fatalf("%s documents updated=%d changed rows=%d baseline stat=%d", pass.name, updates, changedRows, initialUpdates)
		}
		slices.Sort(writes)
		slices.Sort(reads)
		t.Logf("%s writes=900 documents_updated=%d wal_bytes=%d postgres_cpu_usec=%d wall_ms=%d write_p95_us=%d fallback_p95_us=%d",
			pass.name, updates, wal, relayFixtureCPU(t)-cpuBefore, time.Since(started).Milliseconds(), writes[854], reads[27])
	}
	// Exercise a disappeared legacy row and a newly active relay while the
	// candidate is serving, then backfill both populations before rollback.
	run("ALTER TABLE ingest_checkpoints DISABLE TRIGGER trg_search_document_relay_upsert")
	run("ALTER TABLE ingest_checkpoints DISABLE TRIGGER trg_search_document_relay_delete")
	run(`DELETE FROM ingest_checkpoints WHERE relay_url='wss://relay-8.test'`)
	checkpoint(10, "new-group", at.Add(3*time.Hour), 0)
	var legacyHasGone, liveHasGone, legacyHasNew, liveHasNew bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM search_documents WHERE entity_type='relay' AND entity_id='wss://relay-8.test'),
		       EXISTS(SELECT 1 FROM search_documents_live WHERE entity_type='relay' AND entity_id='wss://relay-8.test'),
		       EXISTS(SELECT 1 FROM search_documents WHERE entity_type='relay' AND entity_id='wss://relay-10.test'),
		       EXISTS(SELECT 1 FROM search_documents_live WHERE entity_type='relay' AND entity_id='wss://relay-10.test')
	`).Scan(&legacyHasGone, &liveHasGone, &legacyHasNew, &liveHasNew); err != nil ||
		!legacyHasGone || liveHasGone || legacyHasNew || !liveHasNew {
		t.Fatalf("concurrent reader generations failed their expected pre-repair boundaries: %v", err)
	}
	run(`
		BEGIN;
		ALTER TABLE ingest_checkpoints ENABLE TRIGGER trg_search_document_relay_upsert;
		ALTER TABLE ingest_checkpoints ENABLE TRIGGER trg_search_document_relay_delete;
		SELECT refresh_search_document_relay(relay_url) FROM (
			SELECT relay_url FROM ingest_checkpoints
			UNION SELECT entity_id FROM search_documents WHERE entity_type='relay'
		) keys;
		COMMIT;
	`)
	restored, err := r.SearchDocuments(ctx, "relay", 100)
	if err != nil {
		t.Fatal(err)
	}
	reconstructed, err := r.SearchDocumentsFromCheckpoints(ctx, "relay", 100)
	if err != nil || !reflect.DeepEqual(restored, reconstructed) {
		t.Fatalf("recovered SQL search differs: %v", err)
	}
}

func relayFixtureCPU(t *testing.T) int64 {
	t.Helper()
	container := os.Getenv("REHEARSAL_POSTGRES")
	if container == "" {
		return 0
	}
	output, err := exec.CommandContext(t.Context(), "docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat").Output()
	if err != nil {
		t.Fatal(err)
	}
	var cpu int64
	if _, err := fmt.Sscanf(string(output), "usage_usec %d", &cpu); err != nil {
		t.Fatal(err)
	}
	return cpu
}
