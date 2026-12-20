package trust_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The qa_* relations are confined to the disposable schema. They model one
// generation at a time and use an unlogged aggregate that a restarted publisher
// discards. The existing profile stats row represents the single public value.
func setupStagedQualification(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	execBenchSQL(t, ctx, pool, `
		CREATE TABLE qa_epoch (generation bigint PRIMARY KEY, phase text NOT NULL);
		INSERT INTO qa_epoch VALUES (1, 'applying');
		CREATE TABLE qa_voters (pubkey text PRIMARY KEY);
		CREATE SEQUENCE qa_dirty_revision;
		CREATE TABLE qa_dirty (pubkey text PRIMARY KEY, revision bigint NOT NULL);
		CREATE UNLOGGED TABLE qa_aggregate (pubkey text PRIMARY KEY, n bigint NOT NULL);
	`)
}

type stagedQualification struct {
	conn       *pgxpool.Conn
	pool       *pgxpool.Pool
	generation int64
}

func openStagedQualification(t *testing.T, ctx context.Context, pool *pgxpool.Pool) *stagedQualification {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var held bool
	err = conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended(current_schema(),1932))").Scan(&held)
	if err != nil || !held {
		conn.Release()
		t.Fatalf("acquire publisher session fence = %v (%v)", held, err)
	}
	p := &stagedQualification{conn: conn, pool: pool, generation: 1}
	t.Cleanup(func() { p.disconnect(t) })
	return p
}

func (p *stagedQualification) disconnect(t *testing.T) {
	t.Helper()
	if p.conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Session advisory locks are released when the backend exits. Close can
	// return before Postgres has finished that teardown, so a reopen that
	// immediately calls pg_try_advisory_lock can still see the old fence.
	var pid int32
	if err := p.conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Error(err)
	}
	if err := p.conn.Hijack().Close(ctx); err != nil {
		t.Error(err)
	}
	p.conn = nil
	if pid == 0 || p.pool == nil {
		return
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		var alive bool
		if err := p.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1)", pid).Scan(&alive); err != nil {
			t.Error(err)
			return
		}
		if !alive {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("publisher backend %d stayed connected after disconnect", pid)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (p *stagedQualification) rebuild(t *testing.T, ctx context.Context, costs *recountBenchOutcome) {
	t.Helper()
	tx, err := p.conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// This row lock covers staging reset only. The expensive aggregate is a
	// separate snapshot, during which graph writers can continue to mark.
	tag, err := tx.Exec(ctx, "UPDATE qa_epoch SET phase='applying' WHERE generation=$1 AND phase<>'ready'", p.generation)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("reset pending generation: %v (%v)", tag, err)
	}
	if _, err := tx.Exec(ctx, "TRUNCATE qa_aggregate"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	costs.observe(t, ctx, p.conn, `
		INSERT INTO qa_aggregate
		SELECT e.followed_pubkey, count(*)
		FROM follower_edges e JOIN qa_voters v ON v.pubkey=e.follower_pubkey
		WHERE e.followed_pubkey<>e.follower_pubkey
		GROUP BY e.followed_pubkey
	`)
	if _, err := p.conn.Exec(ctx, "ANALYZE qa_aggregate"); err != nil {
		t.Fatal(err)
	}
}

func (p *stagedQualification) applyPage(t *testing.T, ctx context.Context, cursor string, limit int, costs *recountBenchOutcome) string {
	t.Helper()
	var end string
	if err := p.conn.QueryRow(ctx, `
		SELECT coalesce(max(pubkey),'') FROM (
			SELECT pubkey FROM profile_public_stats WHERE pubkey > $1 ORDER BY pubkey LIMIT $2
		) page
	`, cursor, limit).Scan(&end); err != nil {
		t.Fatal(err)
	}
	if end == "" {
		tag, err := p.conn.Exec(ctx, "UPDATE qa_epoch SET phase='draining' WHERE generation=$1 AND phase='applying'", p.generation)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("finish staged application: %v (%v)", tag, err)
		}
		return ""
	}
	costs.observe(t, ctx, p.conn, `
		UPDATE profile_public_stats p
		SET trusted_follower_count=coalesce(a.n,0)
		FROM profile_public_stats wanted LEFT JOIN qa_aggregate a ON a.pubkey=wanted.pubkey
		WHERE p.pubkey=wanted.pubkey AND wanted.pubkey>$1 AND wanted.pubkey<=$2
		  AND p.trusted_follower_count IS DISTINCT FROM coalesce(a.n,0)
	`, cursor, end)
	return end
}

type dirtyQualificationPage struct {
	keys      []string
	revisions []int64
}

func (p *stagedQualification) dirtyPage(t *testing.T, ctx context.Context, limit int) dirtyQualificationPage {
	t.Helper()
	rows, err := p.conn.Query(ctx, "SELECT pubkey, revision FROM qa_dirty ORDER BY pubkey LIMIT $1", limit)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var page dirtyQualificationPage
	for rows.Next() {
		var key string
		var revision int64
		if err := rows.Scan(&key, &revision); err != nil {
			t.Fatal(err)
		}
		page.keys = append(page.keys, key)
		page.revisions = append(page.revisions, revision)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return page
}

func (p *stagedQualification) drainPage(t *testing.T, ctx context.Context, page dirtyQualificationPage, costs *recountBenchOutcome) {
	t.Helper()
	tx, err := p.conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Match the existing profile public stats lock namespace. A fresh SQL
	// snapshot after these locks avoids reading an earlier graph version.
	if _, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended(pubkey,0) # hashtextextended('profile_public_stats',1))
		FROM (SELECT unnest($1::text[]) AS pubkey ORDER BY 1) keys
	`, page.keys); err != nil {
		t.Fatal(err)
	}
	costs.observe(t, ctx, tx, `
		WITH counted AS (
			SELECT wanted.pubkey, count(v.pubkey) AS n
			FROM unnest($1::text[]) AS wanted(pubkey)
			LEFT JOIN follower_edges e ON e.followed_pubkey=wanted.pubkey AND e.follower_pubkey<>wanted.pubkey
			LEFT JOIN qa_voters v ON v.pubkey=e.follower_pubkey
			GROUP BY wanted.pubkey
		)
		UPDATE profile_public_stats p SET trusted_follower_count=counted.n
		FROM counted WHERE p.pubkey=counted.pubkey AND p.trusted_follower_count IS DISTINCT FROM counted.n
	`, page.keys)
	costs.observe(t, ctx, tx, `
		DELETE FROM qa_dirty d USING unnest($1::text[],$2::bigint[]) AS claimed(pubkey,revision)
		WHERE d.pubkey=claimed.pubkey AND d.revision=claimed.revision
	`, page.keys, page.revisions)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func (p *stagedQualification) tryPublish(t *testing.T, ctx context.Context) bool {
	t.Helper()
	tx, err := p.conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var phase string
	err = tx.QueryRow(ctx, "SELECT phase FROM qa_epoch WHERE generation=$1 FOR UPDATE NOWAIT", p.generation).Scan(&phase)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	if phase != "draining" {
		return false
	}
	// The separate statement observes all dirty writes from transactions
	// that committed before the exclusive generation fence was acquired.
	tag, err := tx.Exec(ctx, "UPDATE qa_epoch SET phase='ready' WHERE generation=$1 AND NOT EXISTS (SELECT 1 FROM qa_dirty)", p.generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return tag.RowsAffected() == 1
}

func mutateStagedQualification(ctx context.Context, tx pgx.Tx, author, target string, add bool) error {
	var phase string
	if err := tx.QueryRow(ctx, "SELECT phase FROM qa_epoch WHERE generation=1 FOR SHARE").Scan(&phase); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended($1,0) # hashtextextended('profile_public_stats',1))
	`, target); err != nil {
		return err
	}
	query := "DELETE FROM follower_edges WHERE followed_pubkey=$2 AND follower_pubkey=$1"
	delta := -1
	if add {
		query = `
			INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
			VALUES ($2,$1,$1,0,1) ON CONFLICT DO NOTHING
		`
		delta = 1
	}
	tag, err := tx.Exec(ctx, query, author, target)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	// The experiment uses one existing stat baseline. A missing stats row
	// stays unknown until the independent observed-count repair creates it.
	if _, err := tx.Exec(ctx, `
		UPDATE profile_public_stats
		SET follower_count=follower_count+$3,
		    trusted_follower_count=trusted_follower_count + CASE
		        WHEN $4 AND EXISTS (SELECT 1 FROM qa_voters WHERE pubkey=$1) THEN $3 ELSE 0 END
		WHERE pubkey=$2
	`, author, target, delta, phase == "ready"); err != nil {
		return err
	}
	if phase != "ready" {
		return markQualificationTarget(ctx, tx, target)
	}
	return nil
}

func markQualificationTarget(ctx context.Context, tx pgx.Tx, target string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO qa_dirty VALUES ($1,nextval('qa_dirty_revision'))
		ON CONFLICT (pubkey) DO UPDATE SET revision=EXCLUDED.revision
	`, target)
	return err
}

func changeStagedQualification(ctx context.Context, pool *pgxpool.Pool, author, target string, add bool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := mutateStagedQualification(ctx, tx, author, target, add); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func assertStagedQualification(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string, wantObserved, wantQualified *int64) {
	t.Helper()
	var observed, qualified *int64
	var status string
	if err := pool.QueryRow(ctx, `
		SELECT p.follower_count, CASE WHEN e.phase='ready' THEN p.trusted_follower_count END,
		       CASE WHEN p.pubkey IS NULL THEN 'unknown' WHEN e.phase<>'ready' THEN 'pending' ELSE 'ready' END
		FROM qa_epoch e LEFT JOIN profile_public_stats p ON p.pubkey=$1
	`, pubkey).Scan(&observed, &qualified, &status); err != nil {
		t.Fatal(err)
	}
	same := func(a, b *int64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
	wantStatus := "ready"
	switch {
	case wantObserved == nil:
		wantStatus = "unknown"
	case wantQualified == nil:
		wantStatus = "pending"
	}
	if status != wantStatus || !same(observed, wantObserved) || !same(qualified, wantQualified) {
		t.Fatalf("profile %q status %q (want %q), observed matches %t, qualified matches %t",
			pubkey, status, wantStatus, same(observed, wantObserved), same(qualified, wantQualified))
	}
}

func TestStagedQualificationWithholdsAndRecovers(t *testing.T) {
	_, pool, _ := setupTrustStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	setupStagedQualification(t, ctx, pool)
	execBenchSQL(t, ctx, pool, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES ('v','v',3,0,'fixture','','{}');
		INSERT INTO qa_voters VALUES ('v');
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ('a','v','v',0,1),('y','v','v',0,1),('z','v','v',0,1);
		INSERT INTO profile_public_stats(pubkey,follower_count,trusted_follower_count,derivation_version)
		VALUES ('a',1,0,1),('b',0,0,1);
	`)
	costs := recountBenchOutcome{}
	publisher := openStagedQualification(t, ctx, pool)
	publisher.rebuild(t, ctx, &costs)
	if publisher.tryPublish(t, ctx) {
		t.Fatal("an unapplied aggregate was published")
	}
	if err := changeStagedQualification(ctx, pool, "v", "a", false); err != nil {
		t.Fatal(err)
	}
	if err := changeStagedQualification(ctx, pool, "v", "b", true); err != nil {
		t.Fatal(err)
	}
	if first := publisher.applyPage(t, ctx, "", 1, &costs); first != "a" {
		t.Fatalf("first page ends at %q", first)
	}
	one, zero := int64(1), int64(0)
	assertStagedQualification(t, ctx, pool, "a", &zero, nil)
	assertStagedQualification(t, ctx, pool, "b", &one, nil)
	assertStagedQualification(t, ctx, pool, "z", nil, nil)
	publisher.disconnect(t)

	publisher = openStagedQualification(t, ctx, pool)
	publisher.rebuild(t, ctx, &costs)
	for cursor := ""; ; {
		cursor = publisher.applyPage(t, ctx, cursor, 1, &costs)
		if cursor == "" {
			break
		}
	}
	stale := publisher.dirtyPage(t, ctx, 10)
	if err := changeStagedQualification(ctx, pool, "v", "a", true); err != nil {
		t.Fatal(err)
	}
	publisher.drainPage(t, ctx, stale, &costs)
	newer := publisher.dirtyPage(t, ctx, 10)
	if strings.Join(newer.keys, ",") != "a" || publisher.tryPublish(t, ctx) {
		t.Fatalf("dirty CAS lost a newer change: %v", newer.keys)
	}
	publisher.drainPage(t, ctx, newer, &costs)

	// A stats baseline materialized after the stage cursor also needs a mark.
	repair, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = repair.Rollback(ctx) }()
	if _, err := repair.Exec(ctx, "SELECT generation FROM qa_epoch WHERE generation=1 FOR SHARE"); err != nil {
		t.Fatal(err)
	}
	if _, err := repair.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended('y',0) # hashtextextended('profile_public_stats',1));
		INSERT INTO profile_public_stats(pubkey,follower_count,derivation_version)
		SELECT 'y',count(*),1 FROM follower_edges WHERE followed_pubkey='y';
	`); err != nil {
		t.Fatal(err)
	}
	if err := markQualificationTarget(ctx, repair, "y"); err != nil {
		t.Fatal(err)
	}
	if err := repair.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertStagedQualification(t, ctx, pool, "y", &one, nil)
	publisher.drainPage(t, ctx, publisher.dirtyPage(t, ctx, 10), &costs)

	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if err := mutateStagedQualification(ctx, writer, "v", "b", false); err != nil {
		t.Fatal(err)
	}
	if publisher.tryPublish(t, ctx) {
		t.Fatal("published past an in-flight writer")
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if publisher.tryPublish(t, ctx) {
		t.Fatal("published with an unprocessed dirty target")
	}
	assertStagedQualification(t, ctx, pool, "b", &zero, nil)
	publisher.drainPage(t, ctx, publisher.dirtyPage(t, ctx, 10), &costs)
	if !publisher.tryPublish(t, ctx) {
		t.Fatal("complete generation stayed pending")
	}
	assertStagedQualification(t, ctx, pool, "a", &one, &one)
	assertStagedQualification(t, ctx, pool, "b", &zero, &zero)
	assertStagedQualification(t, ctx, pool, "y", &one, &one)
	assertStagedQualification(t, ctx, pool, "z", nil, nil)
	if err := changeStagedQualification(ctx, pool, "v", "b", true); err != nil {
		t.Fatal(err)
	}
	assertStagedQualification(t, ctx, pool, "b", &one, &one)
}
