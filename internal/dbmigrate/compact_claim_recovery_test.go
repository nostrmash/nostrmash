package dbmigrate_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// TestCompactClaimRecovery exercises a production-scale synthetic ledger in
// the application schema. It keeps both migration directions disposable.
func TestCompactClaimRecovery(t *testing.T) {
	if os.Getenv("RUN_CLAIM_RECOVERY_PROBE") != "1" {
		t.Skip("run on the disposable hosted database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "claim recovery"), "claim_recovery")
	before := func(name string) bool { return name < "000176_" }
	if err := dbmigrate.MigrateMatching(ctx, pool, "before-compact-claims", before); err != nil {
		t.Fatal(err)
	}
	claimRecoveryExec(t, ctx, pool, `
		INSERT INTO applied_stat_deltas(event_id,projection,applied_at)
		SELECT md5('event:'||e)||md5('fixture:'||e), p.name,
		       timestamptz '2026-10-01 00:00:00+00' + make_interval(secs=>e)
		FROM generate_series(1,140000) e
		CROSS JOIN LATERAL unnest(
		    CASE WHEN e % 31 = 0 THEN ARRAY['profile_public_stats','author_activity_daily','author_hashtag_daily','archived_projection']
		         WHEN e % 3 = 0 THEN ARRAY['profile_public_stats','author_activity_daily']
		         ELSE ARRAY['profile_public_stats'] END
		) p(name);
		CREATE TABLE expected_claims AS TABLE applied_stat_deltas;
		UPDATE retention_scan_cursor SET last_id='past-deleted-event', last_subkey='legacy-projection'
		WHERE target='applied_stat_deltas';
	`)

	// A legacy writer holding a claim lock must abort the bounded migration.
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err := writer.Exec(ctx, "SELECT event_id FROM applied_stat_deltas LIMIT 1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	err = dbmigrate.Migrate(ctx, pool, "blocked-compact-claims")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("migration with an active legacy claim writer: %v", err)
	}
	if err := writer.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var auditRecorded bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations_audit
		WHERE migration_id LIKE 'migrations/000176_%')`).Scan(&auditRecorded); err != nil || auditRecorded {
		t.Fatalf("aborted migration recorded=%t: %v", auditRecorded, err)
	}
	assertClaimRecoveryParity(t, ctx, pool, "applied_stat_deltas")
	assertClaimRecoveryCursor(t, ctx, pool)

	beforeCopy := takeClaimCopySample(t, ctx, pool, "applied_stat_deltas")
	started := time.Now()
	stopSampling := sampleClaimCopyPeak(ctx, pool)
	if err := dbmigrate.Migrate(ctx, pool, "compact-claims-restart"); err != nil {
		_ = stopSampling()
		t.Fatal(err)
	}
	forwardPeak := stopSampling()
	pool.Reset()
	if err := dbmigrate.Migrate(ctx, pool, "compact-claims-restart"); err != nil {
		t.Fatal(err)
	}
	afterCopy := takeClaimCopySample(t, ctx, pool, "applied_stat_delta_keys")
	var registryBytes, claims int64
	if err := pool.QueryRow(ctx, `SELECT pg_total_relation_size('stat_delta_projection_codes'),
		(SELECT count(*) FROM applied_stat_delta_keys)`).Scan(&registryBytes, &claims); err != nil {
		t.Fatal(err)
	}
	t.Logf("forward copy claims=%d old_durable_bytes=%d new_durable_bytes=%d retained_wal_bytes=%d generated_wal_bytes=%d cumulative_temp_bytes=%d sampled_peak=%+v elapsed=%v",
		claims, beforeCopy.relation, afterCopy.relation+registryBytes, afterCopy.retainedWAL, afterCopy.insertLSN-beforeCopy.insertLSN, afterCopy.tempBytes-beforeCopy.tempBytes, forwardPeak, time.Since(started))
	assertClaimRecoveryParity(t, ctx, pool, "applied_stat_deltas")
	assertClaimRecoveryCursor(t, ctx, pool)

	// This is the legacy writer's actual INSERT shape. A schema-aware release
	// must stay in service after commit until a coordinated reverse copy is ready.
	const legacyInsert = `INSERT INTO applied_stat_deltas(event_id,projection)
		VALUES('restored-write','profile_public_stats') ON CONFLICT DO NOTHING`
	if _, err := pool.Exec(ctx, legacyInsert); err == nil {
		t.Fatal("legacy writer unexpectedly wrote to the compatibility view")
	}
	claimRecoveryExec(t, ctx, pool, `
		INSERT INTO applied_stat_delta_keys(event_id,projection_code,applied_at)
		VALUES ('after-upgrade',1,'2026-12-01 00:00:00+00');
		INSERT INTO expected_claims VALUES ('after-upgrade','profile_public_stats','2026-12-01 00:00:00+00');
		DELETE FROM applied_stat_delta_keys WHERE event_id=(SELECT min(event_id) FROM expected_claims WHERE event_id <> 'after-upgrade');
		DELETE FROM expected_claims WHERE event_id=(SELECT min(event_id) FROM expected_claims WHERE event_id <> 'after-upgrade');
	`)

	// Prepare an independently initialized schema 175 rollback target. Copy
	// current rows after v176 writes and removals, including legacy names and
	// the lexical cursor. The migration audit is never modified.
	rollback := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "claim reverse copy"), "claim_rollback")
	if err := dbmigrate.MigrateMatching(ctx, rollback, "legacy-rollback-target", before); err != nil {
		t.Fatal(err)
	}
	var rollbackSchema string
	if err := rollback.QueryRow(ctx, "SELECT current_schema()").Scan(&rollbackSchema); err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	beforeReverse := takeClaimCopySample(t, ctx, pool, "applied_stat_delta_keys")
	schema := pgx.Identifier{rollbackSchema}.Sanitize()
	stopSampling = sampleClaimCopyPeak(ctx, pool)
	defer stopSampling()
	claimRecoveryExec(t, ctx, pool, "BEGIN; "+
		"LOCK TABLE applied_stat_delta_keys,stat_delta_projection_codes,retention_scan_cursor IN SHARE MODE; "+
		"INSERT INTO "+schema+".applied_stat_deltas SELECT event_id,projection,applied_at FROM applied_stat_deltas; "+
		"UPDATE "+schema+".retention_scan_cursor r SET last_id=o.last_id,last_subkey=o.last_subkey "+
		"FROM retention_scan_cursor o WHERE r.target=o.target AND r.target='applied_stat_deltas'; COMMIT")
	afterReverse := takeClaimCopySample(t, ctx, rollback, "applied_stat_deltas")
	reversePeak := stopSampling()
	t.Logf("reverse copy coexistence_bytes=%d generated_wal_bytes=%d cumulative_temp_bytes=%d sampled_peak=%+v elapsed=%v",
		beforeReverse.relation+registryBytes+afterReverse.relation, afterReverse.insertLSN-beforeReverse.insertLSN,
		afterReverse.tempBytes-beforeReverse.tempBytes, reversePeak, time.Since(started))
	assertClaimRecoveryParity(t, ctx, pool, schema+".applied_stat_deltas")
	assertClaimRecoveryCursor(t, ctx, rollback)
	probeClaimRetentionTails(t, ctx, rollback, pool)
	claimRecoveryExec(t, ctx, rollback, legacyInsert)
	claimRecoveryExec(t, ctx, rollback, legacyInsert)
	var retries int
	if err := rollback.QueryRow(ctx, "SELECT count(*) FROM applied_stat_deltas WHERE event_id='restored-write'").Scan(&retries); err != nil || retries != 1 {
		t.Fatalf("restored legacy writer count=%d: %v", retries, err)
	}
}

func claimRecoveryExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, statement string) {
	t.Helper()
	if _, err := pool.Exec(ctx, statement); err != nil {
		t.Fatal(err)
	}
}

func assertClaimRecoveryParity(t *testing.T, ctx context.Context, pool *pgxpool.Pool, target string) {
	t.Helper()
	var differ bool
	sql := "SELECT EXISTS ((TABLE expected_claims EXCEPT TABLE " + target +
		") UNION ALL (TABLE " + target + " EXCEPT TABLE expected_claims))"
	if err := pool.QueryRow(ctx, sql).Scan(&differ); err != nil || differ {
		t.Fatalf("claim rows differ in %s: %t: %v", target, differ, err)
	}
}

func assertClaimRecoveryCursor(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	var id, projection string
	if err := pool.QueryRow(ctx, `SELECT last_id,last_subkey FROM retention_scan_cursor
		WHERE target='applied_stat_deltas'`).Scan(&id, &projection); err != nil || id != "past-deleted-event" || projection != "legacy-projection" {
		t.Fatalf("claim cursor id=%q projection=%q: %v", id, projection, err)
	}
}

type claimCopySample struct {
	relation, insertLSN, retainedWAL, tempBytes int64
}

func takeClaimCopySample(t *testing.T, ctx context.Context, pool *pgxpool.Pool, relation string) claimCopySample {
	t.Helper()
	var s claimCopySample
	if err := pool.QueryRow(ctx, `SELECT pg_total_relation_size($1::regclass),
		pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint,
		(SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),
		(SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database())`, relation).
		Scan(&s.relation, &s.insertLSN, &s.retainedWAL, &s.tempBytes); err != nil {
		t.Fatal(err)
	}
	return s
}

type claimCopyPeak struct {
	DatabaseGrowth, RetainedWAL, TempBytes int64
	Samples                                int
}

func sampleClaimCopyPeak(ctx context.Context, pool *pgxpool.Pool) func() claimCopyPeak {
	measure := func(sampleContext context.Context) (database, retainedWAL, temp int64, err error) {
		err = pool.QueryRow(sampleContext, `SELECT pg_database_size(current_database()),
			(SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),
			(SELECT coalesce(sum(size),0) FROM pg_ls_tmpdir())`).Scan(&database, &retainedWAL, &temp)
		return
	}
	baseline, wal, temp, err := measure(ctx)
	if err != nil {
		return func() claimCopyPeak { return claimCopyPeak{} }
	}
	sampling, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	peak := claimCopyPeak{RetainedWAL: wal, TempBytes: temp, Samples: 1}
	go func() {
		defer close(done)
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sampling.Done():
				return
			case <-ticker.C:
				database, wal, temp, err := measure(sampling)
				if err != nil {
					continue
				}
				peak.DatabaseGrowth = max(peak.DatabaseGrowth, database-baseline)
				peak.RetainedWAL = max(peak.RetainedWAL, wal)
				peak.TempBytes = max(peak.TempBytes, temp)
				peak.Samples++
			}
		}
	}()
	return func() claimCopyPeak {
		cancel()
		<-done
		return peak
	}
}
