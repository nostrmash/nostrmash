package read

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestObservedFollowerCertificates(t *testing.T) {
	// The large fixture is built once. Measure certification independently
	// of concurrent package tests that share the disposable server.
	ctx, cancelSetup := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancelSetup()
	fixtureStarted := time.Now()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "audience_certificate"), "audience_certificate")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	const degree = 42000
	hub := strings.Repeat("a", 64)
	late := strings.Repeat("b", 64)

	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	assertCertificate := func(key string, enrolled bool, want *int64) {
		t.Helper()
		var count *int64
		var verified *time.Time
		err := pool.QueryRow(ctx, `SELECT follower_count, certified_at FROM observed_follower_certificates WHERE pubkey=$1`, key).Scan(&count, &verified)
		if !enrolled && errors.Is(err, pgx.ErrNoRows) {
			return
		}
		if !enrolled || err != nil || (count == nil) != (want == nil) || (verified == nil) != (want == nil) || (want != nil && *count != *want) {
			t.Fatalf("certificate %s: enrolled=%t count=%v time=%v want=%v err=%v", key, enrolled, count, verified, want, err)
		}
	}
	ready := func(key string, count int64) {
		t.Helper()
		assertCertificate(key, true, &count)
	}
	certify := func(key string, limit int, want string) {
		t.Helper()
		var result string
		checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := pool.QueryRow(checkCtx, "SELECT certify_observed_follower_count($1,$2)", key, limit).Scan(&result); err != nil {
			t.Fatal(err)
		}
		if result != want {
			t.Fatalf("certification status = %q, want %q", result, want)
		}
	}
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT 'list-' || n, lpad(to_hex(n), 64, '0'), 100, 3, '', '', '{}'::jsonb
		FROM generate_series(1, $1::integer) n
		UNION ALL SELECT 'late-list', $2, 101, 3, '', '', '{}'::jsonb
	`, degree, late)
	exec(`
		INSERT INTO contact_lists_latest (pubkey, event_id, created_at, contacts_json, derivation_version)
		SELECT pubkey, id, created_at, jsonb_build_array($1::text), 1 FROM events
	`, hub)
	exec(`
		INSERT INTO replaceable_state (pubkey, kind, event_id, created_at, derivation_version)
		SELECT pubkey, kind, id, created_at, 1 FROM events
	`)
	exec(`
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id,
			contact_list_created_at, derivation_version)
		SELECT $1, pubkey, id, created_at, 1 FROM events WHERE id <> 'late-list'
		UNION ALL SELECT $1, $1, 'list-1', 100, 1
		UNION ALL SELECT $1, 'malformed', 'list-1', 100, 1
	`, hub)

	cancelSetup()
	t.Logf("%d-edge certificate fixture setup in %s", degree, time.Since(fixtureStarted))
	ctx, cancelTest := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancelTest()

	assertCertificate(hub, false, nil)
	certify(hub, 50000, "not_enrolled")
	exec("SELECT enroll_observed_follower_certificate($1)", hub)
	assertCertificate(hub, true, nil)
	certify(hub, degree, "edge_budget")

	exec("UPDATE contact_lists_latest SET contacts_json='[]' WHERE event_id='list-2'")
	certify(hub, 50000, "projection_conflict")
	exec("UPDATE contact_lists_latest SET contacts_json=jsonb_build_array($1::text) WHERE event_id='list-2'", hub)

	exec("UPDATE follower_edges SET contact_list_created_at=99 WHERE source_event_id='list-2'")
	certify(hub, 50000, "projection_conflict")
	assertCertificate(hub, true, nil)
	exec("UPDATE follower_edges SET contact_list_created_at=100 WHERE source_event_id='list-2'")
	certify(hub, 50000, "ready")
	ready(hub, degree)

	// Prove the exact authorized ceiling once the historical invalid fixture
	// rows have been removed. The operator path itself never repairs them.
	exec("DELETE FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey IN ($1, 'malformed')", hub)
	proofStarted := time.Now()
	certify(hub, degree, "ready")
	t.Logf("%d-edge certificate proof completed in %s", degree, time.Since(proofStarted))
	ready(hub, degree)

	exec(`DELETE FROM events WHERE id='list-1'`)
	ready(hub, degree-1)
	exec("UPDATE follower_edges SET contact_list_created_at=99 WHERE source_event_id='list-2'")
	assertCertificate(hub, true, nil)
	exec("UPDATE follower_edges SET contact_list_created_at=100 WHERE source_event_id='list-2'")

	// Insert an edge while a certification transaction holds the target row.
	// Its snapshot excludes the uncommitted edge, then the writer must apply
	// the delta to the freshly promoted count before it can commit.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	execCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := tx.Exec(execCtx, "SELECT 1 FROM observed_follower_certificates WHERE pubkey=$1 FOR UPDATE", hub); err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Acquire(execCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Release()
	writerPID := writer.Conn().PgConn().PID()
	done := make(chan error, 1)
	go func() {
		_, err := writer.Exec(execCtx, `
			INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id,
				contact_list_created_at, derivation_version) VALUES ($1,$2,'late-list',101,1)
		`, hub, late)
		done <- err
	}()
	defer func() {
		cancel()
		if done != nil {
			<-done
		}
	}()
	for {
		var blocked bool
		err := tx.QueryRow(execCtx, "SELECT EXISTS(SELECT FROM pg_locks WHERE pid=$1 AND NOT granted)", writerPID).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err := <-done:
			done = nil
			t.Fatalf("writer reached completion before certification: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	var result string
	if err := tx.QueryRow(execCtx, "SELECT certify_observed_follower_count($1, 50000)", hub).Scan(&result); err != nil || result != "ready" {
		t.Fatalf("concurrent certification = %q, %v", result, err)
	}
	if err := tx.Commit(execCtx); err != nil {
		t.Fatal(err)
	}
	err = <-done
	done = nil
	if err != nil {
		t.Fatal(fmt.Errorf("concurrent edge writer: %w", err))
	}
	ready(hub, degree)

	exec("SELECT enroll_observed_follower_certificate($1)", late)
	certify(late, 100, "ready")
	ready(late, 0)
	exec("TRUNCATE follower_edges")
	assertCertificate(hub, true, nil)
}

func TestObservedFollowerCertificatesLockOverlappingReplacements(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "audience_certificate_locks"), "audience_certificate_locks")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	first, second := strings.Repeat("a", 64), strings.Repeat("b", 64)
	authorA, authorB := strings.Repeat("c", 64), strings.Repeat("d", 64)
	for _, target := range []string{first, second} {
		if _, err := pool.Exec(ctx, "SELECT enroll_observed_follower_certificate($1)", target); err != nil {
			t.Fatal(err)
		}
	}
	create := func(author, before string) {
		t.Helper()
		id := "list-" + author[:1]
		for _, stmt := range []string{
			`INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
			 VALUES ($1,$2,100,3,'','','{}')`,
			`INSERT INTO contact_lists_latest (pubkey, event_id, created_at, contacts_json, derivation_version)
			 SELECT $2,$1,100,jsonb_build_array($3::text),1`,
			`INSERT INTO replaceable_state (pubkey, kind, event_id, created_at, derivation_version)
			 VALUES ($2,3,$1,100,1)`,
			`INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
			 VALUES ($3,$2,$1,100,1)`,
		} {
			var err error
			if strings.Contains(stmt, "$3") {
				_, err = pool.Exec(ctx, stmt, id, author, before)
			} else {
				_, err = pool.Exec(ctx, stmt, id, author)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	create(authorA, first)
	create(authorB, second)
	for _, target := range []string{first, second} {
		var status string
		if err := pool.QueryRow(ctx, "SELECT certify_observed_follower_count($1, 10)", target).Scan(&status); err != nil || status != "ready" {
			t.Fatalf("certify %s: %s, %v", target, status, err)
		}
	}

	txA, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txA.Rollback(context.Background()) }()
	txB, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txB.Rollback(context.Background()) }()
	const lock = "SELECT lock_observed_follower_certificates($1, $2)"
	if _, err := txA.Exec(ctx, lock, []string{first}, []string{second, first}); err != nil {
		t.Fatal(err)
	}
	// The second transaction must wait before it deletes its retained edge.
	// An implementation that only locks the first statement instead admits
	// both writers and then deadlocks when each inserts the other's target.
	waiting := make(chan error, 1)
	pid := txB.Conn().PgConn().PID()
	go func() {
		_, err := txB.Exec(ctx, lock, []string{second}, []string{first, second})
		waiting <- err
	}()
	defer func() {
		cancel()
		if waiting != nil {
			<-waiting
		}
	}()
	for {
		var blocked bool
		if err := txA.QueryRow(ctx, "SELECT cardinality(pg_blocking_pids($1)) > 0", pid).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err := <-waiting:
			waiting = nil
			t.Fatalf("opposite replacement acquired locks before the first finished: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	replace := func(tx pgx.Tx, author string) {
		t.Helper()
		if _, err := tx.Exec(ctx, `UPDATE contact_lists_latest
			SET contacts_json=jsonb_build_array($2::text,$3::text) WHERE pubkey=$1`, author, first, second); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM follower_edges WHERE follower_pubkey=$1", author); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
			SELECT target, pubkey, event_id, created_at, 1 FROM contact_lists_latest, unnest($2::text[]) target WHERE pubkey=$1`,
			author, []string{first, second}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	replace(txA, authorA)
	err = <-waiting
	waiting = nil
	if err != nil {
		t.Fatal(err)
	}
	replace(txB, authorB)
	for _, target := range []string{first, second} {
		var count int64
		if err := pool.QueryRow(ctx, "SELECT follower_count FROM observed_follower_certificates WHERE pubkey=$1", target).Scan(&count); err != nil || count != 2 {
			t.Fatalf("certificate %s Count=%d, err=%v", target, count, err)
		}
	}
}
