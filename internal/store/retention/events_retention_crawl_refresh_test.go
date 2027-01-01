package retention

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

type minimumRefresh struct {
	IncrementalStatsReverser
	refreshed []string
}

func (m *minimumRefresh) RefreshProfileTimeJoinedTx(_ context.Context, _ pgx.Tx, keys []string) error {
	m.refreshed = keys
	return nil
}
func TestCrawlRetirementParentLockAndRollback(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "scoped retirement"), "crawl_retirement_lock")
	if err := dbmigrate.MigrateMatching(ctx, pool, "crawl-retirement-prior", func(name string) bool {
		return !strings.HasPrefix(name, "000174_") && !strings.HasPrefix(name, "000186_")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO replaceable_event_purge(event_id,created_at) VALUES ('ordinary-before-upgrade',0)"); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrate.Migrate(ctx, pool, "crawl-retirement-lock"); err != nil {
		t.Fatal(err)
	}
	var untouched bool
	if err := pool.QueryRow(ctx, `
		SELECT crawl_retire_wal_bytes IS NULL AND crawl_retire_spent_at IS NULL
		FROM replaceable_event_purge WHERE event_id='ordinary-before-upgrade'
	`).Scan(&untouched); err != nil || !untouched {
		t.Fatalf("migration changed existing ordinary retirement eligibility: %t (%v)", untouched, err)
	}

	author, old, current := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json,first_seen_at)
		VALUES ($2,$1,3,1,'fixture','','{}',now()-interval '2 days'),($3,$1,3,2,'fixture','','{}',now()-interval '1 day');
	`, author, old, current); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version) VALUES ($1,3,'',$2,2,1)`, []any{author, current}},
		{`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version) VALUES ($1,$2,2,'[]',1)`, []any{author, current}},
		{`INSERT INTO event_relays(event_id,pubkey,relay_url) VALUES ($1,$2,'wss://retirement.example')`, []any{old, author}},
	} {
		if _, err := pool.Exec(ctx, statement.query, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	var spentAt time.Time
	err := pool.QueryRow(ctx, `
		INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at,crawl_retire_spent_at,crawl_retire_attempts)
		VALUES ($1,1,1048576,statement_timestamp(),statement_timestamp(),1) RETURNING crawl_retire_spent_at
	`, old).Scan(&spentAt)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate the winner sequence after a successor is deleted and a
	// subsequent live write replaces the restored predecessor.
	for _, id := range []string{old, current} {
		if _, err := pool.Exec(ctx, `UPDATE replaceable_state SET event_id=$1,created_at=(SELECT created_at FROM events WHERE id=$1) WHERE pubkey=$2 AND kind=3`, id, author); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM replaceable_event_purge WHERE event_id=$1`, old); err != nil {
			t.Fatal(err)
		}
		var preserved bool
		if err := pool.QueryRow(ctx, `SELECT crawl_retire_spent_at=$2 AND crawl_retire_attempts=1 FROM replaceable_event_purge WHERE event_id=$1`, old, spentAt).Scan(&preserved); err != nil || !preserved {
			t.Fatalf("reservation lost on re-promotion: %v", err)
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	age := time.Now().Add(-time.Hour)
	if err := lockCrawlRetirementPredecessor(ctx, tx, old, spentAt, age, age); err != nil {
		t.Fatal(err)
	}

	// An unrelated relay sighting normally takes only the FK KEY SHARE,
	// so it must wait on the predecessor row rather than the coordinate.
	sighting, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sighting.Rollback(ctx) }()
	if _, err := sighting.Exec(ctx, "SET LOCAL lock_timeout='50ms'"); err != nil {
		t.Fatal(err)
	}
	_, err = sighting.Exec(ctx, "INSERT INTO event_relays(event_id,pubkey,relay_url) VALUES ($1,$2,'wss://concurrent.example')", old, author)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("concurrent FK child was not fenced: %v", err)
	}
	_ = sighting.Rollback(ctx)

	useRestrictedCrawlProbeRole(t, ctx, tx)
	n, _, err := checkCrawlRetirementChildren(ctx, tx, old)
	if err != nil || n != 1 {
		t.Fatalf("scoped probe got %d children: %v", n, err)
	}
	if _, err := tx.Exec(ctx, "RESET ROLE"); err != nil {
		t.Fatal(err)
	}
	r := New(pool)
	checker := &minimumRefresh{}
	r.SetIncrementalStatsReverser(checker)
	if err := r.deleteCrawlRetirementPredecessor(ctx, tx, old, spentAt); err != nil {
		t.Fatal(err)
	}
	if len(checker.refreshed) != 1 || checker.refreshed[0] != author {
		t.Fatal("missing profile minimum refresh")
	}
	var removed bool
	if err := tx.QueryRow(ctx, `
		SELECT NOT EXISTS (SELECT 1 FROM events WHERE id=$1)
		   AND NOT EXISTS (SELECT 1 FROM event_relays WHERE event_id=$1)
	`, old).Scan(&removed); err != nil || !removed {
		t.Fatalf("cascade did not apply within transaction: %t (%v)", removed, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var preserved bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM events WHERE id=$1)
		   AND EXISTS (SELECT 1 FROM event_relays WHERE event_id=$1)
		   AND EXISTS (SELECT 1 FROM replaceable_event_purge WHERE event_id=$1 AND crawl_retire_spent_at=$2)
		   AND EXISTS (SELECT 1 FROM contact_lists_latest WHERE event_id=$3)
	`, old, spentAt, current).Scan(&preserved); err != nil || !preserved {
		t.Fatalf("rollback lost event, cascade, spent reservation or winner: %t (%v)", preserved, err)
	}
	// A stale graph edge is not a disposable leaf, even when there is
	// room in the numerical child budget.
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$2,$3,1,1)
	`, current, author, old); err != nil {
		t.Fatal(err)
	}
	guarded, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = guarded.Rollback(ctx) }()
	if err := lockCrawlRetirementPredecessor(ctx, guarded, old, spentAt, age, age); err != nil {
		t.Fatal(err)
	}
	useRestrictedCrawlProbeRole(t, ctx, guarded)
	if _, _, err := checkCrawlRetirementChildren(ctx, guarded, old); !errors.Is(err, ErrCrawlRetirementDeferred) {
		t.Fatalf("unexpected live graph child was allowed: %v", err)
	}
}

func useRestrictedCrawlProbeRole(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	var schema string
	if err := tx.QueryRow(ctx, "SELECT current_schema").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	role := pgx.Identifier{schema + "_probe"}.Sanitize()
	namespace := pgx.Identifier{schema}.Sanitize()
	// The production runtime can read protected references and lock the
	// six supported leaves. The role and its grants roll back with the test.
	for _, sql := range []string{
		"CREATE ROLE " + role + " NOLOGIN",
		"GRANT USAGE ON SCHEMA " + namespace + " TO " + role,
		"GRANT SELECT ON ALL TABLES IN SCHEMA " + namespace + " TO " + role,
		"GRANT UPDATE ON events, author_recent_events, event_relays, event_tags, event_references, event_urls, event_attributes TO " + role,
		"SET LOCAL ROLE " + role,
	} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
}
