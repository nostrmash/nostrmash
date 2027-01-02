package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/model"
)

func TestContactListAcceptanceSerializesWithExpansion(t *testing.T) {
	for _, order := range []struct {
		name         string
		firstTable   string
		wantAdmitted int
	}{
		{name: "expansion first", firstTable: "contact_list_crawl", wantAdmitted: 1},
		{name: "new canonical event first", firstTable: "events", wantAdmitted: 0},
	} {
		t.Run(order.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
			mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
			source, target := strings.Repeat("a", 64), strings.Repeat("b", 64)
			seedExpansionRace(t, ctx, pool, source, target)
			expansionStore, expansionPID := contactListRaceActor(t, ctx, pool)
			canonicalStore, canonicalPID := contactListRaceActor(t, ctx, pool)

			// Pause the operation at its first write after taking the
			// coordinate lock. This probe uses a separate, test-only lock.
			if _, err := pool.Exec(ctx, `
				CREATE FUNCTION contact_list_race_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
				    PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(),73));
				    RETURN NEW;
				END $$`); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, fmt.Sprintf(`
				CREATE TRIGGER contact_list_race_barrier BEFORE INSERT ON %s
				FOR EACH ROW EXECUTE FUNCTION contact_list_race_barrier()`, order.firstTable)); err != nil {
				t.Fatal(err)
			}
			barrier, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = barrier.Rollback(ctx) }()
			if _, err := barrier.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(current_schema(),73))`); err != nil {
				t.Fatal(err)
			}

			type result struct {
				admitted int
				err      error
			}
			expansion := make(chan result, 1)
			startExpansion := func() {
				go func() {
					admitted, err := expansionStore.AdvanceContactListExpansion(ctx, 2, 100)
					expansion <- result{admitted, err}
				}()
			}
			canonical := make(chan error, 1)
			startCanonical := func() {
				go func() {
					canonical <- canonicalStore.InsertCanonicalEvent(ctx, model.Event{
						ID: "newer-list", Pubkey: source, CreatedAt: 2, Kind: 3, RawJSON: []byte("{}"),
					}, nil, "wss://example.test", time.Time{})
				}()
			}
			if order.firstTable == "contact_list_crawl" {
				startExpansion()
				awaitContactListLock(t, ctx, pool, expansionPID)
				startCanonical()
				awaitContactListLock(t, ctx, pool, canonicalPID)
			} else {
				startCanonical()
				awaitContactListLock(t, ctx, pool, canonicalPID)
				startExpansion()
				awaitContactListLock(t, ctx, pool, expansionPID)
			}
			if err := barrier.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if got := <-expansion; got.err != nil || got.admitted != order.wantAdmitted {
				t.Fatalf("admitted %d, want %d (%v)", got.admitted, order.wantAdmitted, got.err)
			}
			if err := <-canonical; err != nil {
				t.Fatal(err)
			}
			if got, err := canonicalStore.CheckContactListCrawl(ctx, source, "prior-list"); err != nil || got != "superseded" {
				t.Fatalf("prior list after new commit = %q (%v)", got, err)
			}
			if exists := crawlExists(t, ctx, pool, target); exists != (order.wantAdmitted > 0) {
				t.Fatalf("target queue row exists = %t after %s", exists, order.name)
			}
		})
	}
}

func seedExpansionRace(t *testing.T, ctx context.Context, pool *pgxpool.Pool, source, target string) {
	t.Helper()
	insertCrawlEvent(t, ctx, pool, "prior-list", source, 3, "{}")
	for _, statement := range []struct {
		sql        string
		parameters []any
	}{
		{`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version) VALUES ($1,3,'','prior-list',1,1)`, []any{source}},
		{`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version) VALUES ($1,'prior-list',1,jsonb_build_array($2::text),1)`, []any{source, target}},
		{`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version) VALUES ($2,$1,'prior-list',1,1)`, []any{source, target}},
		{`INSERT INTO contact_list_crawl(pubkey,hop,expansion_event_id,expansion_done,expansion_max_hops) VALUES ($1,0,'prior-list',FALSE,2)`, []any{source}},
	} {
		if _, err := pool.Exec(ctx, statement.sql, statement.parameters...); err != nil {
			t.Fatal(err)
		}
	}
}

func contactListRaceActor(t *testing.T, ctx context.Context, pool *pgxpool.Pool) (*PostgresStore, int32) {
	t.Helper()
	cfg := pool.Config()
	cfg.MaxConns = 1
	actor, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(actor.Close)
	var pid int32
	if err := actor.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return NewPostgresStore(actor), pid
}

func awaitContactListLock(t *testing.T, ctx context.Context, observer *pgxpool.Pool, pid int32) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		err := observer.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND pid=$1 AND NOT granted)
		`, pid).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("process %d never waited on an advisory lock", pid)
		case <-ticker.C:
		}
	}
}

func TestContactListFirstHopExpansionSkipsUnrelatedFrontier(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	active, inactive, target := strings.Repeat("f", 64), strings.Repeat("a", 64), strings.Repeat("e", 64)
	seedExpansionRace(t, ctx, pool, active, target)
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey, hop, expansion_done)
		SELECT lpad(i::text,64,'0'), 2, true FROM generate_series(1,99998) AS rows(i);
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_seeds (pubkey, is_active) VALUES ($1,true), ($2,false)
	`, active, inactive); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey,hop,expansion_event_id,expansion_done)
		VALUES ($1,0,'prior-list',false)
	`, inactive); err != nil {
		t.Fatal(err)
	}

	pick := func(want string) {
		t.Helper()
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout='350ms'"); err != nil {
				return err
			}
			got, err := selectExpansionCandidate(ctx, tx, 1, true)
			if err == nil && got.pubkey != want {
				return fmt.Errorf("expansion candidate %q, want %q", got.pubkey, want)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	pick(active)
	pick("") // A separate transaction at the end of the page wraps the cursor.
	pick(active)
	if _, err := pool.Exec(ctx, "UPDATE trust_seeds SET is_active=false WHERE pubkey=$1", active); err != nil {
		t.Fatal(err)
	}
	pick("")
	pick("") // Verify the deactivated seed is absent after wrapping.
}
