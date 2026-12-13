package trust_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/store/trust"
)

func TestQualifiedAudienceShadowPublication(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed := strings.Repeat("a", 64)
	near := strings.Repeat("b", 64)
	synthetic := strings.Repeat("c", 64)
	spam := strings.Repeat("d", 64)
	target := strings.Repeat("e", 64)
	zero := strings.Repeat("f", 64)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	assertRead := func(key string, verified bool, wantStatus string, wantCount int64, wantGeneration int64) {
		t.Helper()
		var status string
		var count, generation *int64
		var policy *string
		err := pool.QueryRow(ctx, `
			SELECT status, follower_count, generation, policy
			FROM read_qualified_follower_count($1,$2)
		`, key, verified).Scan(&status, &count, &generation, &policy)
		if err != nil {
			t.Fatal(err)
		}
		if status != wantStatus || (status == "ready" && (count == nil || *count != wantCount)) ||
			(status != "ready" && count != nil) {
			t.Fatalf("read(%s, %v) = %s/%v, want %s/%d", key[:2], verified, status, count, wantStatus, wantCount)
		}
		if wantGeneration == 0 {
			if generation != nil || policy != nil {
				t.Fatalf("disabled publisher leaked provenance %v/%v", generation, policy)
			}
		} else if generation == nil || *generation != wantGeneration ||
			policy == nil || *policy != "local-qualified-genuine-v1" {
			t.Fatalf("generation/policy = %v/%v, want generation %d", generation, policy, wantGeneration)
		}
	}
	assertRead(target, true, "unknown", 0, 0)
	exec(`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed)
	exec(`
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
		VALUES ($1,0,true,0),($2,1,false,1),($3,1,false,NULL),($4,2,false,2)
	`, seed, near, synthetic, spam)
	exec(`INSERT INTO spam_accounts(pubkey) VALUES ($1)`, spam)
	exec(`
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT 'qualification-' || left(pk,1),pk,100,3,'sig','','{}'::jsonb
		FROM unnest($1::text[]) pk
	`, []string{seed, near, synthetic, spam})
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1, pk, 'qualification-' || left(pk,1),100,1
		FROM unnest($2::text[]) pk
	`, target, []string{seed, near, synthetic, spam})
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$1,'qualification-a',100,1),('malformed',$1,'qualification-a',100,1)
	`, seed)
	exec(`INSERT INTO profile_public_stats(pubkey, follower_count, trusted_follower_count, derivation_version) VALUES ($1,4,4,1)`, target)
	advance := func(wantGeneration int64) {
		t.Helper()
		p, err := s.AdvanceQualifiedAudience(ctx)
		if err != nil || p.Generation != wantGeneration || p.Phase != "ready" {
			t.Fatalf("advance = %#v, %v; want ready generation %d", p, err, wantGeneration)
		}
	}
	advance(1)
	assertRead(target, true, "ready", 2, 1)
	assertRead(zero, true, "ready", 0, 1)
	assertRead(seed, true, "ready", 0, 1)
	assertRead(target, false, "unknown", 0, 1)
	var unknownStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM read_qualified_follower_count($1,NULL)`, target).
		Scan(&unknownStatus); err != nil || unknownStatus != "unknown" {
		t.Fatalf("missing observed baseline = %s/%v", unknownStatus, err)
	}

	// A provenance-only update changes neither voting support nor readiness.
	exec(`UPDATE follower_edges SET contact_list_created_at=101 WHERE follower_pubkey=$1`, seed)
	assertRead(target, true, "ready", 2, 1)
	// Cascades from canonical deletion must invalidate precisely the affected target.
	exec(`DELETE FROM events WHERE id='qualification-b'`)
	assertRead(target, true, "pending", 0, 1)
	assertRead(zero, true, "ready", 0, 1)
	advance(1)
	assertRead(target, true, "ready", 1, 1)

	// Simulate failure after overwriting some staged rows. There is no old
	// current count while the generation is incomplete.
	exec(`UPDATE qualified_audience_publication SET phase='draining'`)
	exec(`UPDATE qualified_audience_counts SET follower_count=5 WHERE pubkey=$1`, target)
	assertRead(target, true, "pending", 0, 1)
	// PostgreSQL crash recovery drops both unlogged tables.
	exec(`TRUNCATE qualified_audience_counts, qualified_audience_count_seal`)
	exec(`UPDATE qualified_audience_publication SET phase='ready'`)
	assertRead(target, true, "unavailable", 0, 1)
	assertRead(zero, true, "unavailable", 0, 1)
	advance(1)
	assertRead(target, true, "ready", 1, 1)

	exec(`UPDATE trust_graph_snapshot SET genuine_min_hops=2,refreshed_at=now() WHERE NOT is_seed`)
	exec(`UPDATE trust_graph_snapshot SET refreshed_at=now() WHERE true`)
	advance(2)
	assertRead(target, true, "ready", 2, 2)
	var legacy int64
	if err := pool.QueryRow(ctx, `SELECT trusted_follower_count FROM profile_public_stats WHERE pubkey=$1`, target).Scan(&legacy); err != nil || legacy != 4 {
		t.Fatalf("legacy counter = %d, %v", legacy, err)
	}

	exec(`TRUNCATE follower_edges`)
	assertRead(target, true, "pending", 0, 2)
	advance(2)
	assertRead(target, true, "ready", 0, 2)

	exec(`UPDATE qualified_audience_publication SET expires_at=$1`, time.Now().Add(-time.Minute))
	assertRead(target, true, "stale", 0, 2)
	// An unchanged electorate still requires a rebuild after capture expires.
	// The expiry fast path does not record this edge mutation in the dirty queue.
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$2,'qualification-a',100,1)
	`, target, seed)
	var dirty int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM qualified_audience_dirty_targets`).Scan(&dirty); err != nil || dirty != 0 {
		t.Fatalf("expired capture left dirty revisions: %d/%v", dirty, err)
	}
	exec(`UPDATE trust_graph_snapshot SET refreshed_at=statement_timestamp()`)
	advance(3)
	assertRead(target, true, "ready", 1, 3)
}

func TestQualifiedAudienceResumesDirtyDrain(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed := strings.Repeat("a", 64)
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, []any{seed}},
		{`INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops) VALUES ($1,0,true,0)`, []any{seed}},
		{`INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			VALUES ('qualification-dirty', $1, 1, 3, 'sig', '', '{}')`, []any{seed}},
	} {
		if _, err := pool.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AdvanceQualifiedAudience(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT lpad(i::text,64,'0'), $1, 'qualification-dirty',1,1
		FROM generate_series(1,600) i
	`, seed); err != nil {
		t.Fatal(err)
	}
	// The draft state is durable across worker construction and keeps all
	// counts withheld across multiple bounded dirty-reconciliation slices.
	if _, err := pool.Exec(ctx, `UPDATE qualified_audience_publication SET phase='draining'`); err != nil {
		t.Fatal(err)
	}
	progress, err := s.AdvanceQualifiedAudience(ctx)
	if err != nil || progress.Phase != "draining" || progress.Reconciled != 512 {
		t.Fatalf("first drain = %#v/%v", progress, err)
	}
	key := fmt.Sprintf("%064d", 1)
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM read_qualified_follower_count($1,true)`, key).Scan(&status); err != nil || status != "pending" {
		t.Fatalf("partially drained generation became visible: %s/%v", status, err)
	}
	s = trust.New(pool)
	progress, err = s.AdvanceQualifiedAudience(ctx)
	if err != nil || progress.Phase != "ready" || progress.Reconciled != 88 {
		t.Fatalf("replacement worker drain = %#v/%v", progress, err)
	}
	var count int64
	if err := pool.QueryRow(ctx, `SELECT follower_count FROM read_qualified_follower_count($1,true)`, key).Scan(&count); err != nil || count != 1 {
		t.Fatalf("published count = %d/%v", count, err)
	}
}

func TestQualifiedAudienceDirtyRevisionPreventsStaleRepair(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	seed := strings.Repeat("a", 64)
	target := strings.Repeat("b", 64)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed)
	exec(`INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops) VALUES ($1,0,true,0)`, seed)
	exec(`
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		VALUES ('qualification-dirty-race',$1,1,3,'sig','','{}')
	`, seed)
	if _, err := s.AdvanceQualifiedAudience(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$2,'qualification-dirty-race',1,1)
	`, target, seed)

	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	var writerPID int
	if err := writer.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&writerPID); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Exec(ctx, `DELETE FROM follower_edges WHERE followed_pubkey=$1`, target); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() {
		_, err := s.AdvanceQualifiedAudience(ctx)
		result <- err
	}()
	waitUntilQualificationRepairIsBlocked(t, ctx, pool, writerPID, result)
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM read_qualified_follower_count($1,true)`, target).Scan(&status); err != nil || status != "pending" {
		t.Fatalf("concurrent write lost its invalidation: %s/%v", status, err)
	}

	progress, err := s.AdvanceQualifiedAudience(ctx)
	if err != nil || progress.Reconciled != 1 {
		t.Fatalf("reconcile changed revision = %#v/%v", progress, err)
	}
	var count int64
	if err := pool.QueryRow(ctx, `SELECT follower_count FROM read_qualified_follower_count($1,true)`, target).Scan(&count); err != nil || count != 0 {
		t.Fatalf("published count = %d/%v", count, err)
	}
}

func waitUntilQualificationRepairIsBlocked(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pid int, result <-chan error) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-result:
			t.Fatalf("repair returned before waiting for the writer: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
		var blocked bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))
		`, pid).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			return
		}
	}
}

func TestQualifiedAudienceModerationSupersedesPinnedElectorate(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed := strings.Repeat("a", 64)
	target := strings.Repeat("b", 64)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed)
	exec(`INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops) VALUES ($1,0,true,0)`, seed)
	exec(`INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('moderation-qualified',$1,10,3,'sig','','{}')`, seed)
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$2,'moderation-qualified',10,1)
	`, target, seed)
	check := func(wantStatus string, wantCount, wantGeneration, wantRevision int64) {
		t.Helper()
		var status string
		var generation, revision int64
		var count *int64
		if err := pool.QueryRow(ctx, `
			SELECT status, follower_count, generation, moderation_revision
			FROM read_qualified_follower_count($1,true)
		`, target).Scan(&status, &count, &generation, &revision); err != nil {
			t.Fatal(err)
		}
		if status != wantStatus || generation != wantGeneration || revision != wantRevision ||
			(status == "ready" && (count == nil || *count != wantCount)) ||
			(status != "ready" && count != nil) {
			t.Fatalf("read = %s/%v generation %d moderation %d, want %s/%d generation %d moderation %d",
				status, count, generation, revision, wantStatus, wantCount, wantGeneration, wantRevision)
		}
	}
	advance := func(wantGeneration int64) {
		t.Helper()
		progress, err := s.AdvanceQualifiedAudience(ctx)
		if err != nil || progress.Phase != "ready" || progress.Generation != wantGeneration {
			t.Fatalf("advance = %#v/%v, want ready generation %d", progress, err, wantGeneration)
		}
	}
	advance(1)
	check("ready", 1, 1, 0)
	exec(`INSERT INTO spam_accounts(pubkey) VALUES ($1)`, seed)
	check("pending", 0, 1, 0)
	exec(`INSERT INTO spam_accounts(pubkey) VALUES ($1) ON CONFLICT DO NOTHING`, seed)
	exec(`UPDATE spam_accounts SET pubkey=pubkey`)
	exec(`DELETE FROM spam_accounts WHERE false`)
	// The same genuine graph snapshot can pin a newer moderation revision.
	advance(2)
	check("ready", 0, 2, 1)
	exec(`DELETE FROM spam_accounts WHERE pubkey=$1`, seed)
	check("pending", 0, 2, 1)
	advance(3)
	check("ready", 1, 3, 2)
}

func TestQualifiedAudienceHoldsPublicationDuringModerationAndLiveDrain(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	seed, neighbor := strings.Repeat("a", 64), strings.Repeat("b", 64)
	onlySeed, onlyNeighbor, hub := strings.Repeat("c", 64), strings.Repeat("d", 64), strings.Repeat("e", 64)
	firstBulk, secondBulk := strings.Repeat("0", 63)+"1", strings.Repeat("0", 63)+"2"
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed)
	exec(`
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
		VALUES ($1,0,true,0),($2,1,false,1)
	`, seed, neighbor)
	exec(`
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		VALUES ('race-qualification-seed',$1,10,3,'sig','','{}'),
		       ('race-qualification-neighbor',$2,11,3,'sig','','{}')
	`, seed, neighbor)
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$4,'race-qualification-seed',10,1),($2,$5,'race-qualification-neighbor',11,1),
		       ($3,$4,'race-qualification-seed',10,1),($3,$5,'race-qualification-neighbor',11,1)
	`, onlySeed, onlyNeighbor, hub, seed, neighbor)
	check := func(key, wantStatus string, wantCount, wantRevision int64) {
		t.Helper()
		var status string
		var revision int64
		var count *int64
		if err := pool.QueryRow(ctx, `
			SELECT status, follower_count, moderation_revision
			FROM read_qualified_follower_count($1,true)
		`, key).Scan(&status, &count, &revision); err != nil {
			t.Fatal(err)
		}
		if status != wantStatus || revision != wantRevision ||
			(status == "ready" && (count == nil || *count != wantCount)) ||
			(status != "ready" && count != nil) {
			t.Fatalf("read %s: %s/%v moderation %d, want %s/%d moderation %d",
				key, status, count, revision, wantStatus, wantCount, wantRevision)
		}
	}
	advance := func(wantGeneration int64, wantPhase string, wantReconciled int) {
		t.Helper()
		progress, err := s.AdvanceQualifiedAudience(ctx)
		if err != nil || progress.Generation != wantGeneration || progress.Phase != wantPhase || progress.Reconciled != wantReconciled {
			t.Fatalf("advance = %#v/%v, want generation %d %s with %d reconciled",
				progress, err, wantGeneration, wantPhase, wantReconciled)
		}
	}
	moderator, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = moderator.Rollback(ctx) }()
	if _, err := moderator.Exec(ctx, `INSERT INTO spam_accounts(pubkey) VALUES ($1)`, seed); err != nil {
		t.Fatal(err)
	}
	// The old moderation revision is still visible to pinning. Final
	// publication must defer while the moderator owns the revision lock.
	advance(1, "draining", 0)
	check(hub, "pending", 0, 0)
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT lpad(to_hex(i),64,'0'), $1, 'race-qualification-neighbor',11,1 FROM generate_series(1,600) i
	`, neighbor)
	advance(1, "draining", 512)
	check(firstBulk, "pending", 0, 0)
	// Replace a target already settled in the first batch. Its new dirty
	// revision must join the remaining suffix before the drain completes.
	exec(`DELETE FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey=$2`, firstBulk, neighbor)
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$2,'race-qualification-seed',10,1)
	`, firstBulk, seed)
	advance(1, "draining", 89)
	check(hub, "pending", 0, 0)
	if err := moderator.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	check(hub, "pending", 0, 0)
	advance(2, "ready", 0)
	check(onlySeed, "ready", 0, 1)
	check(onlyNeighbor, "ready", 1, 1)
	check(hub, "ready", 1, 1)
	check(firstBulk, "ready", 0, 1)
	check(secondBulk, "ready", 1, 1)

	// The next assessment has the same voter cardinality and hub count.
	// The exchanged voter changes independent targets and must be applied.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `DELETE FROM spam_accounts WHERE pubkey=$1`, seed); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO spam_accounts(pubkey) VALUES ($1)`, neighbor); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	check(hub, "pending", 0, 1)
	advance(3, "ready", 0)
	check(onlySeed, "ready", 1, 3)
	check(onlyNeighbor, "ready", 0, 3)
	check(hub, "ready", 1, 3)
	check(firstBulk, "ready", 1, 3)
	check(secondBulk, "ready", 0, 3)
}

func TestQualifiedAudienceDisabledWritersFenceFirstActivation(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	seed := strings.Repeat("a", 64)
	target := strings.Repeat("b", 64)
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops) VALUES ($1,0,true,0)
	`, seed); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('initial-qualification',$1,10,3,'sig','','{}')
	`, seed); err != nil {
		t.Fatal(err)
	}

	olderSnapshot, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = olderSnapshot.Rollback(ctx) }()
	var phase string
	if err := olderSnapshot.QueryRow(ctx, `SELECT phase FROM qualified_audience_publication`).Scan(&phase); err != nil || phase != "disabled" {
		t.Fatalf("old snapshot = %s/%v", phase, err)
	}

	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	insertEdge := `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ($1,$2,'initial-qualification',10,1)
	`
	if _, err := writer.Exec(ctx, insertEdge, target, seed); err != nil {
		t.Fatal(err)
	}
	var advisory bool
	if err := writer.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'
			AND classid=15704 AND objid=2
		)
	`).Scan(&advisory); err != nil || advisory {
		t.Fatalf("disabled writer took active graph fence: %v/%v", advisory, err)
	}
	progress, err := s.AdvanceQualifiedAudience(ctx)
	if err != nil || progress.Generation != 0 || progress.Phase != "disabled" {
		t.Fatalf("activation overlapped disabled writer: %#v/%v", progress, err)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	progress, err = s.AdvanceQualifiedAudience(ctx)
	if err != nil || progress.Generation != 1 || progress.Phase != "ready" {
		t.Fatalf("activation after writer commit = %#v/%v", progress, err)
	}
	var count int64
	if err := pool.QueryRow(ctx, `SELECT follower_count FROM read_qualified_follower_count($1,true)`, target).Scan(&count); err != nil || count != 1 {
		t.Fatalf("qualification lost prior writer: %d/%v", count, err)
	}
	// The certificate trigger rejects all non-read-committed writes in a
	// combined schema. Isolate qualification's narrower old-snapshot fence
	// for this assertion. The normal writer test below keeps both active.
	if _, err := pool.Exec(ctx, `
		DO $$ BEGIN
			IF EXISTS (SELECT 1 FROM pg_trigger
				WHERE tgrelid='follower_edges'::regclass AND tgname='observed_follower_edges_inserted') THEN
				ALTER TABLE follower_edges DISABLE TRIGGER observed_follower_edges_inserted;
			END IF;
		END $$
	`); err != nil {
		t.Fatal(err)
	}
	_, err = olderSnapshot.Exec(ctx, insertEdge, strings.Repeat("c", 64), seed)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "40001" {
		t.Fatalf("old repeatable read writer should retry: %v", err)
	}
}

func TestQualifiedAudienceAndObservedCertificatesCompose(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	var installed bool
	if err := pool.QueryRow(ctx, `SELECT to_regprocedure('certify_observed_follower_count(text,integer)') IS NOT NULL`).Scan(&installed); err != nil {
		t.Fatal(err)
	}
	if !installed {
		t.Skip("requires the integrated observed certificate migration")
	}
	seed := strings.Repeat("a", 64)
	neighbor := strings.Repeat("b", 64)
	target := strings.Repeat("c", 64)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed)
	exec(`
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
		VALUES ($1,0,true,0),($2,1,false,1)
	`, seed, neighbor)
	exec(`
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		VALUES ('combined-seed',$1,10,3,'','','{}'),('combined-neighbor',$2,11,3,'','','{}')
	`, seed, neighbor)
	exec(`
		INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		SELECT pubkey,id,created_at,jsonb_build_array($1::text),1 FROM events
	`, target)
	exec(`
		INSERT INTO replaceable_state(pubkey,kind,event_id,created_at,derivation_version)
		SELECT pubkey,kind,id,created_at,1 FROM events
	`)
	insertEdge := `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1,pubkey,id,created_at,1 FROM events WHERE id=$2
	`
	exec(insertEdge, target, "combined-seed")
	exec(`SELECT enroll_observed_follower_certificate($1)`, target)
	var status string
	if err := pool.QueryRow(ctx, `SELECT certify_observed_follower_count($1,16)`, target).Scan(&status); err != nil || status != "ready" {
		t.Fatalf("observed certification = %s/%v", status, err)
	}
	advance := func() {
		t.Helper()
		progress, err := s.AdvanceQualifiedAudience(ctx)
		if err != nil || progress.Phase != "ready" {
			t.Fatalf("qualification advance = %#v/%v", progress, err)
		}
	}
	check := func(wantObserved int64, qualifiedReady bool) {
		t.Helper()
		var observed, qualified *int64
		var qualifiedStatus string
		if err := pool.QueryRow(ctx, `
			SELECT c.follower_count,q.status,q.follower_count FROM observed_follower_certificates c
			CROSS JOIN LATERAL read_qualified_follower_count(c.pubkey,c.follower_count IS NOT NULL) q
			WHERE c.pubkey=$1
		`, target).Scan(&observed, &qualifiedStatus, &qualified); err != nil {
			t.Fatal(err)
		}
		if observed == nil || *observed != wantObserved {
			t.Fatalf("observed = %v, want %d", observed, wantObserved)
		}
		if qualifiedReady && (qualifiedStatus != "ready" || qualified == nil || *qualified != wantObserved) {
			t.Fatalf("qualified = %s/%v, want ready/%d", qualifiedStatus, qualified, wantObserved)
		}
		if !qualifiedReady && (qualifiedStatus != "pending" || qualified != nil) {
			t.Fatalf("qualified = %s/%v, want pending without count", qualifiedStatus, qualified)
		}
	}
	advance()
	check(1, true)
	exec(insertEdge, target, "combined-neighbor")
	check(2, false)
	advance()
	check(2, true)
	exec(`DELETE FROM events WHERE id='combined-seed'`)
	check(1, false)
	advance()
	check(1, true)
	exec(`DELETE FROM follower_edges WHERE source_event_id='combined-neighbor'`)
	check(0, false)
	advance()
	check(0, true)
}
