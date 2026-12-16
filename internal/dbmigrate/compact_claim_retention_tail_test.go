package dbmigrate_test

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

// Keep the deployed schema-173 statement as the control for the same
// physical fixture and lifecycle. The candidate runs the generated query.
const legacyClaimRetentionPage = `
WITH page AS MATERIALIZED (
    SELECT event_id, projection, applied_at
    FROM applied_stat_deltas
    WHERE (event_id, projection) > ($1::text, $2::text)
    ORDER BY event_id, projection LIMIT $3
), removed AS (
    DELETE FROM applied_stat_deltas d USING page p
    WHERE d.event_id = p.event_id AND d.projection = p.projection AND d.applied_at = p.applied_at
      AND d.applied_at < $4
      AND (SELECT 1 FROM events e WHERE e.id = p.event_id LIMIT 1) IS NULL
    RETURNING 1
), last_key AS (
    SELECT event_id, projection FROM page ORDER BY event_id DESC, projection DESC LIMIT 1
)
SELECT coalesce((SELECT event_id FROM last_key), '')::text AS last_id,
       coalesce((SELECT projection FROM last_key), '')::text AS last_subkey,
       (SELECT count(*) FROM page)::bigint AS scanned,
       (SELECT count(*) FROM removed)::bigint AS deleted`

func probeClaimRetentionTails(t *testing.T, ctx context.Context, legacy, compact *pgxpool.Pool) {
	t.Helper()
	for _, pool := range []*pgxpool.Pool{legacy, compact} {
		claimRecoveryExec(t, ctx, pool, `
			INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			SELECT DISTINCT event_id,repeat('b',64),1,0,repeat('a',128),'','{}'::jsonb
			FROM applied_stat_deltas WHERE right(event_id,2) <> 'a7';
			ANALYZE events;
		`)
	}
	claimRecoveryExec(t, ctx, legacy, "ANALYZE applied_stat_deltas")
	claimRecoveryExec(t, ctx, compact, "ANALYZE applied_stat_delta_keys; ANALYZE stat_delta_projection_codes")

	cursor := make([]retentiondb.ScanOrphanedAppliedStatDeltasParams, 5)
	for i := range cursor {
		cursor[i] = retentiondb.ScanOrphanedAppliedStatDeltasParams{
			RowLimit:      5000,
			AppliedBefore: pgtype.Timestamptz{Time: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), Valid: true},
		}
		if err := compact.QueryRow(ctx, `SELECT event_id,projection FROM applied_stat_deltas
			ORDER BY event_id,projection OFFSET $1 LIMIT 1`, i*30000+103).
			Scan(&cursor[i].LastID, &cursor[i].LastSubkey); err != nil {
			t.Fatal(err)
		}
	}
	var control, candidate []time.Duration
	var sumDeleted int64
	for trial := range 3 {
		for _, params := range cursor {
			var oldPage, newPage retentiondb.ScanOrphanedAppliedStatDeltasRow
			var oldTime, newTime time.Duration
			if trial%2 == 0 {
				oldPage, oldTime = readClaimRetentionPage(t, ctx, legacy, params, false)
				newPage, newTime = readClaimRetentionPage(t, ctx, compact, params, true)
			} else {
				newPage, newTime = readClaimRetentionPage(t, ctx, compact, params, true)
				oldPage, oldTime = readClaimRetentionPage(t, ctx, legacy, params, false)
			}
			if oldPage != newPage || oldPage.Scanned != int64(params.RowLimit) {
				t.Fatalf("changed bounded lexical page at %+v: legacy=%+v compact=%+v", params, oldPage, newPage)
			}
			control, candidate = append(control, oldTime), append(candidate, newTime)
			sumDeleted += oldPage.Deleted
		}
	}
	if sumDeleted == 0 {
		t.Fatal("retention probe did not exercise an orphan deletion")
	}
	t.Logf("reused retention pages legacy=%v compact=%v orphans=%d", control, candidate, sumDeleted)

	container := os.Getenv("CLAIM_COLD_POSTGRES_CONTAINER")
	if container == "" {
		return
	}
	if os.Getenv("RUNNER_ENVIRONMENT") != "github-hosted" || legacy.Config().ConnConfig.Host != "localhost" ||
		!regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(container) {
		t.Fatal("disk-cold retention is limited to disposable hosted PostgreSQL")
	}
	defer func() {
		startup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if output, err := exec.CommandContext(startup, "docker", "start", container).CombinedOutput(); err != nil {
			t.Errorf("restore hosted database after retention probe: %v: %s", err, output)
		}
	}()
	control, candidate = nil, nil
	for i, params := range cursor {
		var pages [2]retentiondb.ScanOrphanedAppliedStatDeltasRow
		for offset := range 2 {
			idx := (i + offset) % 2
			pool := []*pgxpool.Pool{legacy, compact}[idx]
			if out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "5", container).CombinedOutput(); err != nil {
				t.Fatalf("stop disposable database: %v: %s", err, out)
			}
			if out, err := exec.CommandContext(ctx, "sudo", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches").CombinedOutput(); err != nil {
				t.Fatalf("drop disposable filesystem cache: %v: %s", err, out)
			}
			if out, err := exec.CommandContext(ctx, "docker", "start", container).CombinedOutput(); err != nil {
				t.Fatalf("start disposable database: %v: %s", err, out)
			}
			legacy.Reset()
			compact.Reset()
			startup, cancel := context.WithTimeout(ctx, 10*time.Second)
			for err := pool.Ping(startup); err != nil; err = pool.Ping(startup) {
				if startup.Err() != nil {
					cancel()
					t.Fatalf("hosted database restart: %v", err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			cancel()
			page, elapsed := readClaimRetentionPage(t, ctx, pool, params, idx == 1)
			pages[idx] = page
			if idx == 0 {
				control = append(control, elapsed)
			} else {
				candidate = append(candidate, elapsed)
			}
		}
		if pages[0] != pages[1] {
			t.Fatalf("cold retention pages differ at %+v: %+v", params, pages)
		}
	}
	t.Logf("disk-cold retention pages legacy=%v compact=%v", control, candidate)
}

func readClaimRetentionPage(t *testing.T, ctx context.Context, pool *pgxpool.Pool, params retentiondb.ScanOrphanedAppliedStatDeltasParams, compact bool) (retentiondb.ScanOrphanedAppliedStatDeltasRow, time.Duration) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var page retentiondb.ScanOrphanedAppliedStatDeltasRow
	start := time.Now()
	if compact {
		page, err = retentiondb.New(tx).ScanOrphanedAppliedStatDeltas(ctx, params)
	} else {
		err = tx.QueryRow(ctx, legacyClaimRetentionPage, params.LastID, params.LastSubkey, params.RowLimit, params.AppliedBefore).
			Scan(&page.LastID, &page.LastSubkey, &page.Scanned, &page.Deleted)
	}
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	return page, elapsed
}
