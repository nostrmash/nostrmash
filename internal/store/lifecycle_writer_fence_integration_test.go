package store_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestLifecycleWriterFenceUpgradeRefusesBusyRelationsAndRetries(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "lifecycle fence upgrade"), "lifecycle_fence")
	const fence = "000183_lifecycle_writer_fence.sql"
	const authority = "000185_lifecycle_canonical_write_authority.sql"
	if err := dbmigrate.MigrateMatching(ctx, pool, "legacy-foundation", func(name string) bool {
		return name < authority && name != fence
	}); err != nil {
		t.Fatal(err)
	}
	policy := lifecycleFixturePolicy(t, 1, "balanced", "")
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	writer := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	for i := range 256 {
		_, raw := lifecycleSigned(t, 1, now, fmt.Sprintf("existing signed note %d", i))
		v := nostr.ParseAndValidate(raw, nostr.Options{})
		if !v.Valid() {
			t.Fatal(v.Err)
		}
		e := v.Event
		err := writer.InsertCanonicalEvent(ctx, model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind,
			CreatedAt: e.CreatedAt, Sig: e.Sig, Content: e.Content, RawJSON: v.RawJSON}, e.Tags, "wss://graph.fixture", now)
		if err != nil {
			t.Fatal(err)
		}
	}

	relations := []string{"events", "event_relays", "event_references", "ingest_checkpoints", "kind_census_events",
		"replaceable_state", "contact_lists_latest", "follower_edges", "search_documents", "pending_meilisearch_syncs"}
	fingerprint := func() string {
		t.Helper()
		var state string
		if err := pool.QueryRow(ctx, `SELECT string_agg(relname||':'||pg_relation_filenode(oid)::text, ',' ORDER BY relname)
			FROM pg_class WHERE relnamespace=current_schema()::regnamespace AND relname=ANY($1)`, relations).Scan(&state); err != nil {
			t.Fatal(err)
		}
		return state
	}
	before := fingerprint()
	throughFence := func(name string) bool { return name <= fence }
	for _, relation := range relations {
		t.Run(relation, func(t *testing.T) {
			active, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = active.Rollback(ctx) }()
			if _, err := active.Exec(ctx, "LOCK TABLE "+pgx.Identifier{relation}.Sanitize()+" IN ROW EXCLUSIVE MODE"); err != nil {
				t.Fatal(err)
			}
			var busy *pgconn.PgError
			if err := dbmigrate.MigrateMatching(ctx, pool, "183", throughFence); !errors.As(err, &busy) || busy.Code != "55P03" {
				t.Fatalf("expected the busy writer to stop the schema cut: %v", err)
			}
			assertLifecycleCount(t, pool, 0, `SELECT count(*) FROM information_schema.columns
				WHERE table_schema=current_schema() AND table_name='lifecycle_policy_state' AND column_name='active_digest'`)
			pending, err := dbmigrate.Pending(ctx, pool)
			if err != nil || len(pending) == 0 || pending[0] != fence {
				t.Fatalf("busy migration unexpectedly advanced its ledger: %v %v", pending, err)
			}
		})
	}
	reader, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(ctx) }()
	for _, relation := range relations {
		if _, err := reader.Exec(ctx, "LOCK TABLE "+pgx.Identifier{relation}.Sanitize()+" IN ACCESS SHARE MODE"); err != nil {
			t.Fatal(err)
		}
	}
	if err := dbmigrate.MigrateMatching(ctx, pool, "183", throughFence); err != nil {
		t.Fatalf("ordinary readers should not prevent the disabled barrier migration: %v", err)
	}
	if after := fingerprint(); after != before {
		t.Fatalf("barrier migration unexpectedly changed the table files: before %s, after %s", before, after)
	}
	assertLifecycleCount(t, pool, 256, `SELECT count(*) FROM events WHERE length(sig)=128`)
	assertLifecycleCount(t, pool, 1, `SELECT count(*) FROM lifecycle_policy_state WHERE active_generation=0 AND proposed_generation=1`)
	assertLifecycleCount(t, pool, 10, `SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
		JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname=current_schema() AND t.tgname='lifecycle_write_barrier' AND t.tgenabled='D'`)
}

func TestLifecycleWriterFenceRefusesLegacyAndPriorGeneration(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	first := lifecycleFixturePolicy(t, 1, "balanced", "")
	second := lifecycleFixturePolicy(t, 2, "archive", "")
	one := store.LifecycleProposalRef{Generation: first.Generation, Digest: first.Digest}
	two := store.LifecycleProposalRef{Generation: second.Generation, Digest: second.Digest}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, first, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, second, one); err != nil {
		t.Fatal(err)
	}
	assertLifecycleCount(t, pool, 10, `SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
		JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname=current_schema() AND t.tgname='lifecycle_write_barrier' AND t.tgenabled='D'`)
	now := time.Now().UTC()
	id, raw := lifecycleSigned(t, 1, now, "write protected by a version fence")
	const insert = `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT $1,v->>'pubkey',$2,1,v->>'sig',v->>'content',v FROM (SELECT $3::jsonb AS v) x`
	if _, err := pool.Exec(ctx, insert, id, now.Unix(), raw); err != nil {
		t.Fatalf("legacy upgrade changed the writer: %v", err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		ALTER TABLE events ENABLE TRIGGER lifecycle_write_barrier;
		ALTER TABLE ingest_checkpoints ENABLE TRIGGER lifecycle_write_barrier;`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`, two.Generation, two.Digest); err != nil {
		t.Fatal(err)
	}
	stale := func(err error) bool {
		var state *pgconn.PgError
		return errors.As(err, &state) && state.Code == "55000"
	}
	// No matching checkpoint row is needed. The barrier protects the
	// statement itself and refuses old versions before any write.
	if _, err := pool.Exec(ctx, `DELETE FROM ingest_checkpoints WHERE false`); !stale(err) {
		t.Fatalf("unbound checkpoint writer was not refused: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BindActiveLifecycleWriter(ctx, tx, one); !stale(err) {
		t.Fatalf("prior writer generation was not refused: %v", err)
	}
	_ = tx.Rollback(ctx)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := store.BindActiveLifecycleWriter(ctx, tx, two); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE events SET content=content WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM ingest_checkpoints WHERE false`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE id=$1`, id); !stale(err) {
		t.Fatalf("transaction-local grant survived commit: %v", err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", id)
}
